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
展示。

## 运行

```sh
docker compose up -d --build      # 页面 http://localhost:8080/
```

环境变量：`CLOCKWATCH_THRESHOLD_MS`（默认 50）、`CLOCKWATCH_INTERVAL_S`
（默认 10）、`CLOCKWATCH_DB`（默认 `/data/clockwatch.sqlite3`）。
SQLite 位于具名卷 `clockwatch-data`，容器/监控进程重启后继续使用旧基线。

`docker compose --profile split up -d` 可把采样器拆成独立服务，与 Web
进程分开重启，仍共享同一 SQLite 文件。

## 页面与接口

- `GET /`：基线、最近采样、判定记录、回放按钮。
- `POST /api/sample`：立即采样一次并评估。
- `POST /api/replay/<scenario>`：回放样例，**不写库**、不改基线。
  - `read_stall`：墙钟读取卡顿，区间过宽 → 证据不足。
  - `host_reboot`：宿主机重启（boot_id 变化）→ 重新建立基线。
  - `backward_step`：墙钟向后跳，整体越线 → backward 异常。

## 自测

```sh
pip install flask pytest
PYTHONPATH=. python3 -m pytest -q
PYTHONPATH=. python3 scripts/selfcheck.py
```
