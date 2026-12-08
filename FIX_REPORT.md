# 时钟判定交错问题修复报告

日期：2026-12-08 · 分支：main（工作区修复，未提交）

## 1. 问题复现（修复前）

原入库流程 `Sampler.run_once()` 是一串**各自独立提交**的操作：
`add_sample` → `get_baseline()` → `get_baseline_sample_id()`（两次独立读）
→ `evaluate` → `add_evaluation` → `set_baseline`，没有事务把它们绑成一个
提交单元，进程内只有写方法上的线程锁，跨进程（split 模式两个容器共享
SQLite）更没有任何串行化。用脚本化样本走真实 `Sampler.run_once()` 复现：

1. **迟到旧读数被当成宿主机重启、基线回滚**：先入库较晚开始读钟的 N
   （`boot-A, t1=2.0s`，成为基线 #1），再入库开始更早的 O
   （`boot-A, t1=1.0s`）。旧逻辑用 O 对 N 判定，因
   `cur.t1_ns < base.t1_ns` 命中 `boot_changed()`，输出
   `baseline_reestablished / host_reboot`（“CLOCK_BOOTTIME 小于基线中的
   读数，疑似宿主机已重启”），并把基线改写成旧样本 O（#2）。
2. **判定引用错基线**：按旧代码的步骤做受控交错——T1 已读到基线样本 B=#1
   （`get_baseline()`），T2 完整跑完把基线移到 S2=#3，T1 随后才执行
   `get_baseline_sample_id()` 拿到 #3。结果判定区间按 #1 算出
   `(4,999,920 .. 5,000,080) ns`，判定记录却链接 `baseline_id=3`；
   用链接的 #3 重算应为 `(-25,000,080 .. -24,999,920) ns`，
   页面“基线 #”与展开的两笔样本因此对不上。

## 2. 修复内容

### 2.1 新增统一入库流程 `clockwatch/pipeline.py`

- `ingest_sample(store, sample, threshold_ns)` 是独立采样器、Web 内置采样
  线程与「立即采样」按钮**唯一**的入库入口；`Sampler.run_once(sample=None)`
  变成薄适配器（生产路径自行 `take_sample("live")`，测试/核验可注入样本）。
- 整个入库单元在 `Store.transaction()` 提供的单个
  `BEGIN IMMEDIATE` 写事务内完成，顺序为：
  1. 读**入库时刻有效**的 baseline 行（只此一份，判定与记录链接共用它的
     `sample_id`）；
  2. 迟到旧样本守卫；
  3. 插入 samples；
  4. `evaluate(cur, baseline, T)`；
  5. 插入 evaluations，`baseline_id` 就是实际参与计算的基线样本 id；
  6. 按决策在同一事务内 upsert baseline。
  提交一起生效，异常/进程死亡整体回滚；SQLite 写锁 + 进程内
  `RLock` 同时串行化跨进程与同进程并发。
- **迟到旧样本规则**：样本按第一次 `CLOCK_BOOTTIME` 读数 `t1_ns` 排序。
  同一 `boot_id` 下，只要 `samples` 中存在 `t1_ns > 本样本.t1_ns` 的
  已提交样本（取最新一笔），本样本即判定为迟到旧样本：不插入 samples、
  不评估、不写 evaluations、不动基线；向新表 `discards` 写一条含中文原因与
  `superseded_by_sample_id` 的审计记录，返回
  `kind="discarded", discarded=true`。守卫查的是全部已入库样本而非仅当前
  基线，所以“较新一笔证据不足、基线未动”时旧样本照样舍弃。
- **新 boot_id 不受守卫影响**：守卫严格按 `boot_id` 限定；新 boot 样本
  正常进入 `evaluate`，命中 boot 变化即重建基线（已有测试与自检覆盖）。

### 2.2 `clockwatch/store.py`

- SCHEMA 增加 `discards` 表与索引（`CREATE TABLE IF NOT EXISTS`，旧库
  启动自动升级）；新增 `recent_discards()`；新增 `transaction()`
  上下文（`isolation_level=None` + 显式 `BEGIN IMMEDIATE`，异常 ROLLBACK，
  关闭连接）；抽出 `_baseline_row_to_sample()`。原有低层方法全部保留，
  旧测试与外部用法不变。
- **并发首启加固**：实测发现两个进程同时创建同一个全新 SQLite 文件时，
  首个 `PRAGMA journal_mode=WAL` 切换可能立即抛 `database is locked`
  （`timeout` 未能覆盖该模式切换冲突）。`Store.__init__` 现在对
  建库/WAL/建表整体做最多 25 次、指数退避（0.2 s 起、上限 2 s）的重试；
  `_connect()` 把 PRAGMA 移入 try 并显式设置 `busy_timeout`，确保失败时
  连接关闭。修复后 3 轮 × 2 进程同时 `sampler --once` 初始化同一新库，
  6/6 进程 rc=0、日志无 OperationalError，每个库恰好 2 samples/2 evaluations。

### 2.3 `clockwatch/web.py` 与页面 `templates/index.html`

- `POST /api/sample` 改走新流程，返回体新增 `discarded / discard_reason /
  superseded_by_sample_id / evaluation_id / baseline_sample_id /
  baseline_changed` 以及序列化后的 `current_sample / baseline_sample`；
  结果（含舍弃原因）写入 Flask 会话 `manual_notice`（设置了 secret key，
  可用 `CLOCKWATCH_SECRET_KEY` 固定）。
- `GET /` 弹出并渲染该通知：页面顶部新增彩色横幅
  `#manual-notice`（舍弃为橙色 `notice-discarded`），重载后在**原网页**
  明示“立即采样 #—：该样本已舍弃（discarded）”及完整原因；前端
  `postJSON()` 不再 `alert(JSON)`，改为 POST 后 `location.reload()` 让
  横幅与各表展示最后完整提交，按钮有“采样中…”状态与失败提示。
- 判定记录表新增「实际比较的两笔样本」列，每条记录可展开看到基线与本次
  两笔样本的原始 `t1/wall/t2`、偏移区间、宽度、boot_id、来源、墙钟 UTC
  （首次无基线时明示）；表下新增「舍弃的迟到样本」表。

### 2.4 配置与 Compose split 拓扑

- `config.py` 新增 `CLOCKWATCH_EMBEDDED_SAMPLER`（默认 `1`，保持
  `docker compose up` 一体模式行为不变）；`web.main()` 据此决定是否启动
  Web 内置采样线程。
- 新增 `docker-compose.split.yml` override：split profile 下把
  `clockwatch` 服务的 `CLOCKWATCH_EMBEDDED_SAMPLER` 置 `0`，使
  `docker compose --profile split -f docker-compose.yml -f
  docker-compose.split.yml up -d --build` 启动的两个服务恰好对应题目要求的
  两路：独立 `sampler` 服务（周期采样）与原网页「立即采样」按钮；两者仍
  共享 `clockwatch-data` 卷上的同一 SQLite 与同一入库流程。直接
  `docker compose --profile split up -d`（不带 override）也正确，只是
  多一路 Web 内置线程，交错安全性不变。
- `README.md` 补充判据/守卫语义、两种启动命令、接口字段与自测/实测方式；
  `Dockerfile` 注释更新。无新增第三方依赖。

### 2.5 测试与核验脚本

- 新增 `tests/test_interleaving.py`（11 项）：不足证据下的迟到舍弃、
   conclusive 新样本移基线后旧样本不再误报重启、新 boot 仍重建、顺序样本
  不误舍、所有判定区间与链接两笔样本重算一致、42 线程×独立 Store 乱序
  并发不变量、事务中途失败整体回滚、`Sampler.run_once(sample=...)`
  适配器、Flask 真实客户端下舍弃响应+页面横幅、正常采样横幅与证据列。
- 扩展 `scripts/selfcheck.py`（10 → 18 项）：加入上述交错/舍弃/新 boot/
  链接一致性，以及用补丁在真实 Flask app 上验证“舍弃原因出现在原网页
  横幅”。
- 新增 `scripts/verify_interleave.py`：在无 Docker 守护进程的环境里，用与
  Compose 服务完全相同的模块命令、环境变量和共享 SQLite 文件拉起真实
  独立采样器进程与真实 Web 进程做端到端实测（见下）。

## 3. 实测结果

环境：本机无 docker CLI/daemon、无用户命名空间（无法运行 Docker），
Python 3.11.2；用 `/tmp/pylibs` 引导安装 flask 3.1.3 / pytest 9.2 / PyYAML
（仅测试环境，不进仓库依赖）。

### 3.1 自动化测试

- `PYTHONPATH=/tmp/pylibs:. python3 -m pytest -q` →
  **39 passed**（原 28 项全部保持通过 + 新增 11 项）。
- `PYTHONPATH=/tmp/pylibs:. python3 scripts/selfcheck.py` →
  **18/18 checks passed**。其中关键输出：
  - 300 ms 宽、中心在 +50 ms 的较新样本判为
    `偏移变化范围 -100.0..200.0 ms，跨越 ±50 ms 门限，证据不足`，基线
    保持 #1；
  - 随后 t1 更早的 O 被舍弃：
    `…较晚开始读钟的样本 #2（t1=2000000000 ns）已完整入库…即使取代它的
    较新样本当时证据不足`；基线仍为 #1，samples 无 O，discards 1 行；
  -  conclusive 新样本（基线移到 #2）后，t1=1.5 s 的迟到 O 被舍弃，
    不再产生 host_reboot；
  - 新 boot `boot-NEW` 正常 `baseline_reestablished`，且判定链接旧基线
    #1、新基线为本次 #4；
  - Web 端舍弃 POST 返回 `discarded=true`，`GET /` HTML 含
    `manual-notice` / `notice-discarded` / `迟到的旧样本已舍弃` / `#5`。

### 3.2 两路交错 + 进程退出真机核验（`scripts/verify_interleave.py`）

加固 Store 并发首启后最终一轮工作目录
`/tmp/clockwatch-verify-_2vxa6rk/`（日志含 `webA.log/samA.log/
webB.log/samC.log/webC.log`），**18/18 checks passed**；此前两轮
（`yha0m0rd` 等）同样 18/18。

- **场景 A（两路交错）**：原生启动 `python -m clockwatch.web`
  （`CLOCKWATCH_EMBEDDED_SAMPLER=0`，端口绑定 127.0.0.1 随机）与
  `python -m clockwatch.sampler --interval 0.2`，共享同一 SQLite；
  独立采样器运行期间，40 个线程并发 `POST /api/sample`：
  - A1 40/40 HTTP 200；
  - A2 响应分布随调度在各轮分别为
    `{'normal': 20, 'discarded': 20}`、`{'normal': 21, 'discarded': 19}`
    与最终轮 `{'normal': 28, 'discarded': 12}`——真实时钟读取在“先读
    t1、后抢入库锁”的窗口里确实发生 t1 倒序，守卫把这些迟到旧样本全部
    正确舍弃（舍弃数量随负载变化，正是题目所述交错场景的真实复现）；
  - A3 原网页 HTTP 200 且含「实际比较的两笔样本」；
  - A4 库内全部判定逐条用其链接的两笔样本重算区间，各轮
    **mismatches=0**（最终轮 evaluations=43/samples=44，1 条差值来自
    两次计数之间采样器又提交了一个完整事务，非不一致）。
- **场景 B（确定性迟到旧样本 → 原网页提示）**：驱动经同一
  `ingest_sample` 先种真实 boot_id 的基线 #1，再种 t1 比当前 boottime
  晚 120 s 的同 boot 样本 #2（normal，基线移到 #2）；随后用带 Cookie
  的 HTTP 客户端点「立即采样」（真实 Web 进程读钟，t1≈当前时刻 < #2）：
  - B2 POST 200 且 `discarded=true`、原因含“迟到的旧样本”、
    `superseded_by_sample_id=2`；
  - B3 同一会话 `GET /` 的 HTML 含横幅与原因文案（`manual-notice`、
    `notice-discarded`、`迟到的旧样本已舍弃`、`#2`）；
  - B4 `discards` 审计行存在且指向 #2；B5 被舍弃的手动样本未进入
    samples（表内仅 #1、#2）。
- **场景 C（进程中途退出）**：采样器以 50 ms 间隔运行约 1.6 s 提交
  28 个完整单元后 `kill -9`（rc=-9）：
  - C2 库内 28 samples / 28 evaluations，链接重算 mismatches=0；
  - C3/C4 子进程在 `transaction()` 内插入一条样本后 `os._exit(137)`
    （未 COMMIT），重开库查询 `source='crash-driver'` 行数为 0——事务
    随进程死亡回滚；
  - C5 基线仍是最后完整提交 #28；
  - C6/C7 新起 `sampler --once` 成功，其判定 `baseline_id=28` 确实引用
    持久化的旧基线（normal 后基线移到 #29）；
  - C8 再启 Web 打开 `/`，页面显示最后提交的基线 #29（HTTP 200，
    含“当前基线”）。
- **一体模式冒烟**：以默认（内置采样线程开）环境启动
  `python -m clockwatch.web`（interval 0.5 s），`/healthz` 正常；约 6 s 内
  内置线程提交到 #12，两次手动 POST 分别为 #13/#14 normal；随后页面
  200（39,640 字节），基线卡与“最近一次采样”均显示 #18，日志中线程与
  请求路径都走 `[normal]` 入库。
- **Compose 静态核对**：`docker-compose.yml` 与
  `docker-compose.split.yml` 均通过 YAML 解析；两个服务都挂载
  `clockwatch-data:/data`；`sampler` 服务 `profiles: ["split"]`、
  命令为 `python -m clockwatch.sampler`；模拟 Compose 环境映射合并后
  split Web 的 `CLOCKWATCH_EMBEDDED_SAMPLER="0"` 生效，默认 compose
  不设该变量（配置默认 True）。所有 Python 文件 `py_compile` 通过。
- **并发首启实测**：加固前两个进程同时初始化同一全新库会有 1 个进程在
  `PRAGMA journal_mode=WAL` 处 `database is locked` 退出；加固后
  3 轮 × 2 进程并发 `sampler --once` 全部 rc=0、无锁错误，每库
  2 samples / 2 evaluations（第二个进程正确对第一笔基线完成判定）。
- **修复前后对照**：修复前 `/tmp/repro_bug.py` 中 BUG1=True（旧样本被
  判 host_reboot、基线回滚 #2）、受控链接错配可复现；修复后同一脚本
  输出 `BUG1: False`、交错段 `mismatches: 0`，O 被 discarded、基线留在
  #1。

## 4. 余项与建议

1. **Docker Compose 实机演示未在本沙箱执行**：环境内没有 docker CLI/
   daemon，且禁止 user namespace，无法运行 dockerd/rootless Docker；
   已用与 Compose 服务等价的原生双进程（相同 `python -m` 命令、相同
   环境变量、同一 SQLite 文件）完成全部交错与退出实测，Compose 文件
   仅做了静态校验。在有 Docker 的机器上执行以下命令即可复现题目要求的
   两个服务与网页演示：
   ```sh
   docker compose --profile split \
     -f docker-compose.yml -f docker-compose.split.yml up -d --build
   # 打开 http://localhost:8080/ ，持续点“立即采样”，
   # 观察判定记录展开的两笔样本、顶部舍弃横幅与“舍弃的迟到样本”表；
   # docker compose --profile split -f docker-compose.yml \
   #   -f docker-compose.split.yml logs -f sampler 观察周期采样。
   docker compose --profile split \
     -f docker-compose.yml -f docker-compose.split.yml down
   ```
   若评测环境直接用 README 旧命令 `docker compose --profile split up -d`
   （不带 override），功能同样正确（多一路 Web 内置线程，共用同一流程）。
2. 浏览器人工走查（深色/浅色下横幅与 `<details>` 证据展开）未做截图；
   HTML 已由 Flask 测试客户端与真实 HTTP 抓取断言关键元素。
3. 跨容器的时钟一致性依赖宿主机同一内核的 `CLOCK_BOOTTIME` 与
   `/proc/sys/kernel/random/boot_id`——Docker 容器共享宿主机内核，
   与原生双进程一致；若未来把两个采样器部署到不同主机，则 t1 顺序守卫
   不再适用（当前部署形态为同机共享卷，无此问题）。
4. 本次未执行 git commit（任务未要求）；工作区保留全部改动与新增文件，
   原有 28 项测试与新增 11 项均通过。
