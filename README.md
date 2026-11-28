# 故障日志 TCP 中继 · 联调台

门店通过 TCP 上传故障日志，**发完即关闭发送方向（half-close）**，等待中心回传
整包的 SHA-256 回执。本项目提供：

- **两级 TCP 中继**（`relay/`，同一镜像起两个实例）：门店 → 第一跳 → 第二跳 → 中心
- 一个可调慢读、可模拟异常断开的**模拟中心接收端**（`center/`）
- 一个带 **Flask 联调页**的门店上传器（`webapp/`），可在网页经双跳中继试传内置日志包
- 联调页逐段显示三段拨号结果（已拨通 / 拨号失败 / 未发起 / 无法确认）
- 一套 **docker compose** 一键启动

## 快速开始

```bash
docker compose up --build
# 打开联调页
open http://localhost:8080
```

| 服务   | 端口                | 作用                                  |
|--------|---------------------|---------------------------------------|
| web    | 8080                | Flask 联调页 + 上传器子进程           |
| relay  | 9000 / 9090         | 第一跳中继数据面 / 观测 stats HTTP     |
| relay2 | 9200 / 9190         | 第二跳中继数据面 / 观测 stats HTTP     |
| center | 9100（容器内）      | 模拟中心接收端                        |

链路为 `门店 → relay(9000) → relay2(9200) → center(9100)`，两端沿用原有的
`FAULTLOG/1` 线协议；中继不解析载荷，正常传完后上传器照常核对整包 SHA-256 回执。

网页可调参数：日志包大小、中心每读一段的睡眠毫秒（**调慢本地接收端**）、
中心/门店在指定字节数后 RST（模拟异常断开）。页面实时显示发送端实收的
progress 与回执、逐段拨号结果，并每秒刷新中继内部观测（会话状态、两方向队列峰值、背压状态）。

## 三段拨号结果

试传结束后，页面逐段显示：

1. 门店 → 第一跳中继
2. 第一跳中继 → 第二跳中继
3. 第二跳中继 → 中心

每段落在四种状态之一：

- **已拨通**：该段的 TCP 连接已建立。
- **拨号失败**：显示该段的实际错误（如 `ConnectionRefusedError`、拨号超时）。
- **未发起**：因为上一段没有拨通，本段根本没有拨号。
- **无法确认**：观测通道不可达、仍在拨号/结果未落定，或按地址找不到本次试传的会话。

“未发起”与“无法确认”严格区分：中继记录 `.dial.center_attempted`，只有从未
发起过下一跳拨号才判“未发起”；发起过但结果未知一律判“无法确认”。

关键语义：

- **已拨通一经记录就不会撤销。** 第二跳拨不通中心时，第一跳至第二跳的连接
  会被中继拆除，但该段仍记为“已拨通”；拆连不改写拨号结果。
- **并发试传互不串扰。** 每一跳都用上一跳拨号的本地地址作键关联：
  上传器上报首跳 `sockname`，第一跳中继把它与 client 侧 `peername` 对齐，
  并将第二跳的 `sockname` 记在会话里；第二跳中继再以同样方式对齐。
  每段结果都只来自本次试传自己的连接链。查询时还会按任务开始时间过滤，
  排除源端口复用命中的旧会话。

观测接口：`GET /stats`（全量会话）与 `GET /session?client_local=<host:port>`
（按门店本端地址精确查找）。

## 线协议（明文，仅用于联调）

```
门店 -> 中心:  FAULTLOG/1 <size> <slow_ms> <abort_after>\n
               <size> 字节日志包，随后 shutdown(SHUT_WR)
中心 -> 门店:  每行一个 JSON
               {"type":"progress","ack":<已读字节>}
               {"type":"receipt","sha256":"<整包摘要>","size":<字节数>}
               {"type":"error","message":"..."}
```

中继**不解析载荷**，只按字节双向搬运并正确转达 half-close。

## 关键语义与实现保证

1. **先转完已读数据，再转达关闭**
   某方向读到 EOF 后，pump 先把该方向队列排空，再向对端 `write_eof()`；
   另一方向不受影响，可继续传输（如中心在门店 half-close 后继续回回执）。

2. **每方向用户态缓存硬上限 64 KiB**（`RELAY_BUF_LIMIT` 可调）
   每条会话每个方向一个有界 `bytearray` 队列。目的端慢读、传输缓冲达到高水位时，
   新数据进入该队列；队列达上限即对源端 `pause_reading()` 形成 TCP 背压，
   pump 排空后再 `resume_reading()`。stats 中的 `max_buffered` 即队列历史峰值。
   受 asyncio “读入一批后才能暂停读取”的模型限制，单批读入上限被设为同量级
   （`transport.max_size`），稳态严格不超限，仅可能有一个读批的粒度性超出。

3. **中心慢读不影响反向进度**
   两个方向各有独立 pump 与 Event。中心慢读只会阻塞 `client->center`，
   `center->client` 的 progress 通道持续流动——上传因中心慢读而等待时，
   门店仍持续收到中心发出的进度（见慢读场景实测）。

4. **任一端异常断开即释放两侧并标记失败**
   未走完 FIN 流程的关闭（RST/重置）判为异常，会话置 `failed` 并记录根因侧，
   立即 `abort()` 两侧连接释放资源；联调页对应任务显示失败。中继主动拆除的
   对侧关闭被识别为连锁反应，不会误报根因。

5. **拨号结果与拆连解耦**
   会话记录 `dial.client`（门店侧拨号）与 `dial.center`（中继向下一跳拨号）。
   `dial.center.ok` 一经记录即为事实：第二跳拨不通中心时，第二跳中继会
   拆除门店侧连接，但第一跳中继“第一跳至第二跳已拨通”这一记录保持不变。
   第二跳拨号有超时（`RELAY_CONNECT_TIMEOUT`，默认 10s），不可达时尽快
   收敛为“拨号失败”并带出 `OSError`/超时原文。

## 本地无 Docker 运行（开发）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

python -m center &
CENTER_HOST=127.0.0.1 CENTER_PORT=9100 RELAY_STATS_PORT=9190 \
  RELAY_LISTEN_PORT=9200 python -m relay &
CENTER_HOST=127.0.0.1 CENTER_PORT=9200 RELAY_STATS_PORT=9090 \
  RELAY_LISTEN_PORT=9000 python -m relay &
RELAY_HOST=127.0.0.1 RELAY_PORT=9000 \
  RELAY_STATS_URL=http://127.0.0.1:9090 \
  RELAY2_STATS_URL=http://127.0.0.1:9190 \
  python -m webapp.app
```

在本地跑两级中继时，第二跳的观测地址要通过 `RELAY2_STATS_URL` 告诉网页；
未配置时“第二跳中继 → 中心”会显示为“无法确认”。

也可直接用上传器命令行（单跳或双跳均可，取决于 `--relay-port`）：

```bash
python -m webapp.uploader --relay-host 127.0.0.1 --size 1048576 --slow-ms 40
```

## 测试

```bash
python -m unittest discover -s tests -v
```

`tests/test_relay_e2e.py` 覆盖单跳中继核心：正常上传 + half-close + 回执、
慢读背压下反向进度持续、64 KiB 缓存上限、EOF 在数据排空后才转达、中心/门店
异常、中心不可达快速失败。

`tests/test_two_hop_dial.py` 在同一事件循环内拉起 center 与两级真实中继，覆盖：
双跳正常传完且三段均“已拨通”、第二跳拨不通中心时第一跳仍记为已拨通（拆连不撤销）、
拨号失败段带实际错误、并发试传按各自地址归属不串扰、观测不可达时判为无法确认。

## 目录结构

```
common/protocol.py   线协议编解码
relay/core.py        中继核心：有界队列 + 每方向 pump + half-close/背压/故障处理 + 拨号记录
relay/__main__.py    中继进程：TCP 监听 + stats/session HTTP
center/server.py     模拟中心：慢读、progress、SHA-256 回执、异常 RST
webapp/uploader.py   门店上传器（half-close、收回执、上报首跳本地地址）
webapp/dial.py       三段拨号结果判定（地址归属、四种状态、实际错误）
webapp/app.py        Flask 联调页（任务管理、SSE 事件流、stats/拨号结果接口）
webapp/templates|static  前端页面
tests/               端到端测试
```
