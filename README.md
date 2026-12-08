# 时钟偏移排查 (clockwatch)

值班员排查看机日志时间对不上的 Flask 页面：定时采样本机墙钟
（`CLOCK_REALTIME`），并用 `CLOCK_BOOTTIME` 为每次采样建立不确定度区间，
据此判断墙钟相对基线是否越线。

## 判据

一次采样按 `boottime -> wall -> boottime` 读取：

    t1 --- (wall W) --- t2

`CLOCK_BOOTTIME` 单调且不受墙钟步进影响，所以该采样时刻的偏移
`W - boottime` 落在 `[W - t2, W - t1]`，区间宽度 `t2 - t1` 就是这次读取的
不确定度。

与基线样本 `b` 比较，偏移**变化**区间为 `[cur.lo - b.hi, cur.hi - b.lo]`：

| 条件 | 结论 | 基线 |
|---|---|---|
| 区间整体 > +门限 | 异常，方向 `forward` | 更新 |
| 区间整体 < −门限 | 异常，方向 `backward` | 更新 |
| 区间整体在 ±门限内 | 正常 | 更新 |
| 区间跨越任一门限 | 证据不足 | **沿用上一基线** |
| 无基线 / boot_id 变化 / boottime 变小（宿主机重启） | 重新建立基线 | 更新 |

异常与「证据不足」两种结果都带出圈定时段的**两笔采样**：基线样本与本次样本
（原始 t1/wall/t2、偏移区间、采样宽度、boot_id、采样 id），页面上按判定记录
展开即可看到实际比较的两笔样本；每条判定记录的 `baseline_id` 就是判定时在
入库事务内读到的那条基线。

### 两路采样交错与迟到旧样本

独立采样器（split 模式的 `sampler` 服务）、Web 进程内置采样线程与页面
「立即采样」按钮，全部走同一个原子入库流程
`clockwatch.pipeline.ingest_sample`（`Sampler.run_once` 只是它的适配器）。
一次入库在**单个 SQLite 写事务**（`BEGIN IMMEDIATE`）内完成：

1. 读取入库时刻有效的基线；
2. 迟到旧样本守卫；
3. 写入本次样本；
4. 用该基线做偏移判定；
5. 写入判定记录（链接实际比较的两笔样本）；
6. 提交应有的基线更新。

采样、判定、基线更新一起提交；进程中途退出（或被 `kill -9`）时未提交的
事务整体回滚，页面与下次采样只以最后一次完整提交为准。多进程/多线程之间由
SQLite 写锁 + 进程内锁串行化，不会再出现「判定用的是 A 基线、记录链接的是
B 基线」。

样本的先后按**第一次 `CLOCK_BOOTTIME` 读数 `t1_ns`** 排序，而不是入库
自增 id。同一 `boot_id` 下，只要已有 `t1_ns` 更晚（更晚开始读钟）的样本
完整入库，后到的旧样本一律舍弃：不判定、不写 samples、不移动基线，并在
`discards` 表留一条带原因与取代样本 id 的审计记录——**即使那笔较新样本
当时证据不足（insufficient、基线未动）也一样舍弃**。手动采样被舍弃时，
`POST /api/sample` 返回 `discarded=true` 与 `discard_reason`，页面重载后
在顶部横幅原样提示原因，下方「舍弃的迟到样本」表可查全部记录。遇到**新的
boot_id** 不受守卫影响，仍按判据重建基线。

## 运行

```sh
docker compose up -d --build      # 一体模式：页面 http://localhost:8080/
```

一体模式下 Web 进程内置一个采样线程，定时采样与「立即采样」共用入库流程。

split 模式把周期采样拆成独立服务，并通过 override 关掉 Web 进程的内置采样
线程，使两路采样恰好是「独立采样器服务」与「页面立即采样按钮」：

```sh
docker compose --profile split \
  -f docker-compose.yml -f docker-compose.split.yml \
  up -d --build
```

> 直接 `docker compose --profile split up -d`（不带 override）也能工作：
> 此时 Web 内置线程与独立采样器都在采样，但三者仍共用同一套原子流程与
> 守卫，交错正确性不变；override 只是把周期采样收敛到独立服务一路。

环境变量：`CLOCKWATCH_THRESHOLD_MS`（默认 50）、`CLOCKWATCH_INTERVAL_S`
（默认 10）、`CLOCKWATCH_DB`（默认 `/data/clockwatch.sqlite3`）、
`CLOCKWATCH_EMBEDDED_SAMPLER`（默认 `1`；split override 设为 `0`）。
SQLite 位于具名卷 `clockwatch-data`，容器/监控进程重启后继续使用旧基线。

## 页面与接口

- `GET /`：基线、最近采样、判定记录（每条可展开实际比较的两笔样本原始读数）、
  舍弃记录、手动采样结果横幅、回放按钮。
- `POST /api/sample`：立即采样一次并走共享原子入库流程。返回判定字段以及
  `discarded` / `discard_reason` / `superseded_by_sample_id`；被舍弃时
  `sample_id` 为 `null`，原因同时通过会话提示在 `GET /` 顶部横幅展示。
- `POST /api/replay/<scenario>`：回放样例，**不写库**、不改基线。
  - `read_stall`：墙钟读取卡顿，区间过宽 → 证据不足。
  - `host_reboot`：宿主机重启（boot_id 变化）→ 重新建立基线。
  - `backward_step`：墙钟向后跳，整体越线 → backward 异常。
- `GET /healthz`：存活检查。

## 自测与实测

```sh
pip install flask pytest pyyaml
PYTHONPATH=. python3 -m pytest -q          # 39 项：判据、持久化、交错守卫、页面
PYTHONPATH=. python3 scripts/selfcheck.py  # 18 项端到端自检（含交错/舍弃/页面横幅）
```

`scripts/verify_interleave.py` 是不带 Docker 守护进程时的真机核验脚本：它以
与 Compose `split` 相同的命令和环境启动独立采样器进程与 Web 进程（共享同一
SQLite 文件），实测 40 并发「立即采样」与周期采样交错、确定性迟到旧样本经
真实 HTTP 被舍弃并在原网页提示、`kill -9` 采样进程与事务中途死亡后的恢复：

```sh
PYTHONPATH=. python3 scripts/verify_interleave.py
```

在有 Docker 的环境中，再按上面的 split 命令起两个服务，打开
http://localhost:8080/ 连续点击「立即采样」并观察判定记录与舍弃表即可演示。
