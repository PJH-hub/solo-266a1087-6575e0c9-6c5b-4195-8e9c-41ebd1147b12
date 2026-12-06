# TFTP 裸机引导与诊断日志回传服务（FastAPI + UDP TFTP + Docker Compose）

裸机装机场景下，引导环境可能还没有 HTTP 客户端。本服务在**同一个进程、同一个 UDP 套接字**内提供两类 TFTP 能力：

- **RRQ 读引导文件**（既有能力）：RFC 1350 `octet` 读请求，固定 512 字节块，严格停等 + 超时重传 + 重试耗尽失败；
- **WRQ 回传诊断日志**（本次新增）：运维先经 FastAPI 填写本单接收上限（**最多 1 MiB**），取得**本单专用文件名**；引导环境用 `octet WRQ` 把装机失败日志发回同一 UDP 服务；服务端按 512 字节块接收、共享暂存额度并发管控、整块日志强制空尾块收尾、**完整落盘且 API 可取回后才发最后 ACK**、末块重传幂等确认；
- **FastAPI（TCP 8000）**：引导版本上传/换版/状态查询，日志接收单建单/列表/详情/内容取回/额度查询，传输记录查询，OpenAPI 文档（`/docs`）；
- **本地卷持久化**：引导版本、active 指针、日志订单与已完成日志都存放在 Docker 命名卷 `/data`；用原卷重启后日志仍可经 API 取回；
- **故障隔离**：一笔日志接收被拒/超时/超额/写盘失败只清理本笔，其他日志并发、引导 RRQ 下载、HTTP 版本上传均不中断。

---

## 1. 需求对照

### 1.1 诊断日志 WRQ 回传（本次任务）

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| 运维 API 填写接收上限（最多 1 MiB），取得本单专用文件名 | `app/main.py` `POST /api/log-orders`；`app/logs.py` `LogOrderStore.create_order` | JSON `{"max_bytes": 1..1048576, "note": ..., "order_id"?}`；超限/非整数/缺字段 → 400，ID 冲突 → 409；返回 `order.id` 与专用 `filename="logs/<order_id>.log"` |
| 原 UDP 服务接收 octet WRQ，仍用 512 字节块 | `app/tftp.py` `TftpServer._handle_wrq` / `WriteSession`；`parse_wrq` | 与 RRQ 共用 UDP 69（或 `TFTP_PORT`）单套接字，按客户端地址 demux；WRQ 受理先回 `ACK block 0`，DATA 从块 1 开始；非 octet → ERROR code=4 |
| 并发接收共用的暂存字节额度，不足可在受理或收块时拒绝 | `app/logs.py` `StagingQuota`；`config.py` `LOG_STAGING_QUOTA`；`tftp.py` 两道闸门 | 额度只计“暂存文件已写字节”；受理时 `remaining<=0` → ERROR code=3（受理拒绝）；每块写入前 `charge()` 失败 → ERROR code=3（收块拒绝） |
| 本单上限在收块时强制执行 | `WriteSession.handle_datagram` | `bytes_written + len(payload) > order.max_bytes` → ERROR code=2，本笔失败清理；恰好等于上限允许（含整块+空尾） |
| 其他上传和引导下载不因这笔失败中断 | 会话/订单/额度全部按单隔离 | 每笔独立 `WriteSession`、独立暂存文件与记账；失败只收尾本单；已实测失败日志与并发 RRQ 下载、HTTP 版本上传同时进行均成功（`tests/verify_logs.py` L7） |
| 每个接收单同时只收一笔 | `TftpServer._write_sessions_by_order` | 同单异地址在途 WRQ → ERROR code=2；同地址重复 WRQ（ACK0 丢失重发）→ 幂等重发 ACK0，不建第二会话 |
| 重复 DATA 不重复写入 | `WriteSession` 块号状态机 | 仅 `block == next_block` 写入；`block < next_block` 的重复/重传块只重发对应 ACK，计入 `duplicate_data_blocks` |
| 整块大小的日志须收到空尾块 | `WriteSession._finalize_terminal` + `examples/tftp_upload.py.build_log_blocks` | 长度恰为 512 整数倍时，客户端补发 0 字节 DATA（块 N+1）作为终止块；服务端收到 `<512` 块（含 0 字节）才提交完成；2048B/512B/0B 均实测 |
| 完整落盘且可从 API 取回后才发最后 ACK | `WriteSession._finalize_terminal` 顺序 | 先 `flush/close` → `LogOrderStore.commit_completed`（fsync + `os.replace` 原子改名 + meta.json 原子写）→ 再 `send_ack(final_block)`；测试在“首个末 ACK 到达客户端”的回调里立刻调 API 取回，断言内容一致（L2） |
| 重试期限内重传末块仍确认原结果 | `WriteSession` completed 分支 | 完成后收到末块重传 → 按原块号重发同一个 ACK，`final_ack_retransmissions++`，不重新提交；实测丢末 ACK 后客户端重传、服务端补确认，1500B 短末块重传后 size/sha 不变、`commits=1` |
| 超时/超额/写盘失败清除未完成内容，原单可重传 | `WriteSession._fail_and_cleanup` + 看门狗 `_watchdog`；`LogOrderStore.discard_staging/mark_failed` | 空闲 `LOG_IDLE_TIMEOUT` 无 DATA → 超时失败；三类失败都删 `log.staging`、订单置 `failed`、释放额度；同一 `filename` 新 WRQ 即重传（L4/L5/L9 实测） |
| 完成或失败均释放暂存额度 | `WriteSession._release_quota`（恰好一次） | 完成提交后释放 charged 字节；失败收尾释放；`GET /api/log-quota` 可观测，全部场景后 `used_bytes=0` |
| 已完成日志不可覆盖 | `LogOrderStore.commit_completed` 守卫 + `_handle_wrq` 完成检查 | 已 completed 订单的新 WRQ → TFTP ERROR code=6；API 无写/删接口，`/content` 只读；覆盖尝试后原内容不变（L8） |
| 用原卷重启仍可取回 | `LogOrderStore._load` + 命名卷 `/data` | 启动扫描 `logs/orders/*/meta.json`，有 `log` 即 completed；重启后 API 取回逐字节一致，已完成单仍拒绝 WRQ（L8） |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml` | 新增 `LOG_MAX_LIMIT/LOG_STAGING_QUOTA/LOG_IDLE_TIMEOUT` 环境变量；命名卷 `tftp-boot-data` → `/data`；发布 8000/tcp 与 69/udp |
| 附本地 WRQ 和 API 示例 | `examples/tftp_upload.py`、`examples/log_order.sh` | 零依赖 WRQ 客户端（含 `--drop-final-ack` 丢确认注入）；shell 脚本一键“建单→WRQ→API 取回 cmp” |
| 交付前实测核对 | `tests/verify_logs.py` | **94 项端到端断言全部通过**（并发 4 笔、额度两类拒绝、超限、超时、写盘失败注入、末 ACK 丢失、重复块、单飞、重启持久化、示例脚本） |

### 1.2 引导文件 RRQ 下载（既有能力，保持不变）

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI 提供新版上传 | `app/main.py` `POST /api/versions` | multipart 流式落盘，SHA-256，返回版本元数据；可选 `activate=true` |
| 单个引导文件小于 16 MiB | `app/config.py`、`storage.py` | 硬上限 `16*1024*1024`，累计 `>=` 即拒绝（**恰好 16 MiB 也返回 413**） |
| UDP 接受 octet RRQ、固定 512 块 | `app/tftp.py` `TftpServer`/`TransferSession` | 单套接字按客户端地址 demux；忽略选项 |
| 换版钉扎 | `_handle_rrq` / `TransferSession` | RRQ 到达瞬间快照 active `VersionInfo`；在途传输与重发始终用旧版 |
| 严格停等 + 超时重传 + 重试耗尽失败 | `TransferSession` 状态机 | ACK 块号必须等于 `awaited_block`；重发缓存报文不重复读文件 |
| 512 整数倍空尾块收尾 | `PHASE_EMPTY_TAIL_*` | 最后满块 ACK 后发块 N+1 的 0 字节 DATA 并等 ACK 才 completed |
| 失败隔离 | 会话按地址独立 | 一笔失败只关闭自己的句柄/任务，监听套接字与其他会话不受影响 |
| 卷持久化重启恢复 | `VersionStore._load` + compose 命名卷 | 版本目录 `versions/<id>/{meta.json,file}` + `active.json` |
| 既有核对脚本 | `tests/verify.py` | **59 项断言全部通过**（本次改动后复跑仍全绿，无回归） |

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── __init__.py          # 版本 1.1.0
│   ├── __main__.py          # python -m app 本地启动入口
│   ├── config.py            # 环境变量：16MiB/512、日志 1MiB 上限、暂存额度、空闲超时
│   ├── storage.py           # 引导版本存储、16MiB 边界、active 指针
│   ├── logs.py              # 【新】日志订单存储、正式日志原子提交、StagingQuota 共享额度
│   ├── registry.py          # 传输记录注册表（RRQ 读会话与 WRQ 写会话共用）
│   ├── tftp.py              # 单 UDP 服务：RRQ 读状态机 + WRQ 写状态机（核心）
│   └── main.py              # FastAPI 路由 + lifespan 启停 TFTP（含 /api/log-orders*）
├── examples/
│   ├── tftp_upload.py        # 【新】零依赖 TFTP WRQ 客户端（含丢末 ACK 注入/重传）
│   ├── log_order.sh         # 【新】API 建单 + WRQ 上传 + API 取回比对 一键示例
│   ├── tftp_download.py     # 零依赖 TFTP RRQ 下载客户端（含丢 ACK 注入）
│   ├── tftp_get.sh          # 系统 tftp / busybox / 自带下载客户端自动选择
│   └── upload.sh            # curl 引导版本上传/换版示例
├── tests/
│   ├── verify.py            # 引导下载端到端核对（59 项）
│   └── verify_logs.py       # 【新】日志 WRQ 回传端到端核对（94 项，自启三个隔离服务）
├── Dockerfile
├── docker-compose.yml       # 含新增 LOG_* 环境变量
├── requirements.txt         # fastapi / uvicorn[standard] / python-multipart
├── .dockerignore
└── README.md
```

运行期卷布局（`DATA_DIR`，容器内即 `/data`）：

```
/data
├── active.json                         # 当前激活引导版本指针
├── versions/<version_id>/{meta.json,file}
└── logs/orders/<order_id>/
    ├── meta.json                       # 订单：filename/max_bytes/status/size/sha256/时间戳/error
    ├── log                             # 已完成日志（不可覆盖；GET /content 读它）
    └── log.staging                     # 接收中暂存（完成原子 rename 为 log；失败/超时删除）
```

---

## 3. Docker Compose 启动

```bash
# 在仓库根目录
docker compose up -d --build

# 看日志（可看到 RRQ/WRQ、每块/重传/完成/拒绝原因）
docker compose logs -f tftp-boot-server

# 健康检查（含日志上限与额度快照）
curl -s http://127.0.0.1:8000/healthz | python3 -m json.tool
```

发布端口：`8000/tcp`（API）与 `69/udp`（TFTP，RRQ 与 WRQ 共用）。数据保存在命名卷 `tftp-boot-data`（卷名 `tftp-boot-data`）；
如需直接用宿主机目录，把 `docker-compose.yml` 中的 `tftp-data:/data` 改为 `./data:/data`。

停止并清理数据卷：`docker compose down -v`（普通 `down` 保留卷，日志与版本都在）。

> TFTP 采用**单 UDP 套接字**始终监听/应答 69，RRQ 与 WRQ 都按客户端地址 demux，
> Compose 只需发布 `69/udp`，不存在“每传输临时端口在 NAT 后不可达”的问题。

---

## 4. 诊断日志回传：API 建单 + 本地 WRQ 示例（重点）

### 4.1 整体时序

```
运维/脚本                FastAPI :8000                 UDP :69  TftpServer
   │  POST /api/log-orders      │                            │
   │  {max_bytes:≤1MiB}        │ 建单落 meta(pending)        │
   │◄── 201 {id, filename} ────│                            │
   │                            │                            │
   │  引导环境（无 HTTP 也可，只要有 TFTP 客户端）            │
   │  WRQ logs/<id>.log octet ──────────────────────────────►│ 查单/额度/单飞校验
   │◄────────────────────────── ACK block 0 ────────────────│ 开 log.staging
   │  DATA block1 (512) ───────────────────────────────────►│ 校验上限/额度→写暂存
   │◄────────────────────────── ACK block 1 ────────────────│
   │  ... 停等 ...                                            │
   │  DATA block N (≤512 终止块，或整块时的 0 字节空尾) ─────►│ fsync+rename log+meta
   │                                                            │ （API 此刻可取回）
   │◄────────────────────────── ACK block N（最后 ACK）──────│ 提交成功后才发
   │  GET /api/log-orders/<id>/content ◄──── 日志逐字节返回 ──│
```

若最后 ACK 丢失：引导端超时重传末块 → 服务端发现该单已 completed 且块号等于 `final_block`
→ **重发同一个 ACK**（不写盘、不提交），客户端据此结束。

### 4.2 第一步：API 填写接收上限，取得专用文件名

```bash
# 造一个模拟装机诊断日志（示例 2048 字节，恰为 4 个 512 块）
head -c 2048 /dev/urandom > /tmp/diag-2048.log

curl -sS -X POST http://127.0.0.1:8000/api/log-orders \
  -H 'Content-Type: application/json' \
  -d '{"max_bytes": 2048, "note": "bare-metal install failed at disk probe"}' \
  | python3 -m json.tool
```

响应（关键字段）：

```json
{
  "order": {
    "id": "lo-32040cdbda34",
    "filename": "logs/lo-32040cdbda34.log",
    "max_bytes": 2048,
    "note": "bare-metal install failed at disk probe",
    "status": "pending",
    "size": null,
    "sha256": null,
    "created_at": "2026-12-06T07:16:20+00:00",
    "completed_at": null,
    "error": null
  },
  "tftp": {"mode": "octet", "filename": "logs/lo-32040cdbda34.log",
           "host": "127.0.0.1", "port": 69},
  "hint": "在引导环境用 TFTP octet WRQ 向服务端上传该 filename；完成后 GET .../content 取回日志。"
}
```

规则：

| 项 | 规则 |
| --- | --- |
| `max_bytes` | 必填整数，`1 <= max_bytes <= 1048576`（1 MiB，由 `LOG_MAX_LIMIT` 限定天花板）；越界/非整数/缺失 → `400` |
| `order_id` | 可选；缺省自动生成 `lo-<12 hex>`；自定义需匹配 `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`；重复 → `409` |
| `filename` | 本单专用，固定为 `logs/<order_id>.log`；WRQ 时精确匹配，也接受只发 basename `<order_id>.log` |
| 订单状态 | `pending`（建单/失败后可重传）→ `receiving`（WRQ 受理）→ `completed` / `failed` |

> 运维流程也可以先按预计日志大小填 `max_bytes`（例如 `1048576` 给满 1 MiB）；
> 超过本单上限的日志会在收块时被拒，原单改小日志后可重传，不需要重新建单。

### 4.3 第二步：用本地 WRQ 客户端回传（零依赖）

```bash
# 把上一步响应里的 filename 填到 --name
python3 examples/tftp_upload.py \
  --host 127.0.0.1 --port 69 \
  --name logs/lo-32040cdbda34.log \
  --file /tmp/diag-2048.log
```

输出示例（2048B 整块 → 5 个 DATA，最后一个是 0 字节空尾块）：

```
WRQ 上传完成：logs/lo-32040cdbda34.log <- /tmp/diag-2048.log，2048 字节，
5 个 DATA 块（末块号 5），收到 ACK 记录 5 条，DATA 发送 5 次
```

一键脚本（内部完成建单、WRQ、API 取回、`cmp` 比对、打印订单状态）：

```bash
./examples/log_order.sh /tmp/diag-2048.log 2048 "install failure log"
# 非默认地址/端口：
BASE_URL=http://127.0.0.1:8000 TFTP_PORT=69 ./examples/log_order.sh /tmp/diag.log 1048576
# 注入“末块首个 ACK 丢失”：
DROP_FINAL_ACK=1 ./examples/log_order.sh /tmp/diag-2048.log 2048
```

### 4.4 第三步：从 API 取回日志

```bash
# 下载并比对
curl -sS http://127.0.0.1:8000/api/log-orders/lo-32040cdbda34/content \
  -o /tmp/lo-32040cdbda34.log
cmp /tmp/diag-2048.log /tmp/lo-32040cdbda34.log && echo "内容一致"

# 订单详情（状态/大小/sha256/时间戳/失败原因）
curl -sS http://127.0.0.1:8000/api/log-orders/lo-32040cdbda34 | python3 -m json.tool

# 列表 + 额度
curl -sS http://127.0.0.1:8000/api/log-orders | python3 -m json.tool
curl -sS http://127.0.0.1:8000/api/log-quota | python3 -m json.tool
```

`GET /api/log-orders/{id}/content`：仅 `completed` 单返回 `application/octet-stream`
（下载文件名 `<order_id>.log`）；订单不存在 → 404；未完成/失败 → 409。

### 4.5 末块确认丢失的故障注入与预期

```bash
# 2048B = 4 个满块 + 块5(0 字节空尾)；丢弃块 5 的首个 ACK
python3 examples/tftp_upload.py --name logs/<order>.log --file /tmp/diag-2048.log \
  --drop-final-ack --timeout 0.3 --retries 20
```

确定性结果（`tests/verify_logs.py` L2 实测计数）：

- 客户端：打印 `[inject] 丢弃块 5 的第 1 个 ACK`，0.3s 超时后重传块 5，收到第 2 个 ACK 后成功；
- 服务端日志：`末块 5 被重传：重发最终 ACK 5（原结果 size=2048 sha256=...，不重复写入）`；
- 写单记录：`final_ack_retransmissions>=1`、`duplicate_data_blocks>=1`、`commits=1`、`file_size=2048`；
- API 取回 sha256 与原文一致。对 1500B（末块为 472B 短块）做同样注入时，
  若服务端错误地把重复末块再写一遍，大小会变成 1972；实测始终为 1500、sha 不变。

### 4.6 引导环境里的标准 TFTP 客户端（WRQ/PUT）

本服务实现 RFC 1350 写方向子集（octet、固定 512 块、ACK0 起手、空尾语义）。
引导环境若带标准客户端，可直接使用订单文件名，例如：

```bash
# tftp-hpa / 经典 BSD tftp（交互式 put）
printf 'mode octet\nput /tmp/diag.log logs/lo-xxxxxxxxxxxx.log\nquit\n' | tftp 127.0.0.1 69

# BusyBox tftp（-p 上传，-l 本地文件，-r 远程文件名）
busybox tftp -p -l /tmp/diag.log -r logs/lo-xxxxxxxxxxxx.log 127.0.0.1 69
```

> 本沙箱未安装 tftp-hpa/BusyBox 且无 Docker 引擎，WRQ 互通以仓库自带、严格按
> RFC 1350 实现的 `tftp_upload.py` 做端到端验证（94 项断言）；RRQ 读方向的真实
> tftp-hpa 5.2 / BusyBox 1.35 互通记录见 §9（沿用基线交付环境实测）。

### 4.7 日志订单与写单传输字段

`GET /api/log-orders` 返回 `counts{pending,receiving,completed,failed}` 与 `quota`；
`GET /api/log-quota` 返回：

```json
{"total_bytes": 8388608, "used_bytes": 0, "remaining_bytes": 8388608, "active_receives": 0}
```

每笔 WRQ 同时登记到 `GET /api/transfers`（与 RRQ 读传输同一注册表），写单记录额外包含：

| 字段 | 含义 |
| --- | --- |
| `direction` | 固定 `"write"`（读会话为 `"read"` 风格的旧字段集，无此键） |
| `order_id` / `order_filename` / `max_bytes` | 对应接收单与上限 |
| `status` | `in_progress` / `completed` / `failed`（传输会话状态；订单状态另见 `/api/log-orders`） |
| `file_size` / `blocks_written` | 唯一按序写入的字节数 / 块数（重复块不计） |
| `awaited_block` / `acked_block` / `final_block` | 下一个期望块 / 最后已发 ACK 块 / 终止块号 |
| `data_datagrams_received` | 收到的 DATA 报文总数（含重传） |
| `duplicate_data_blocks` | 块号小于期望的重复 DATA 数（只补 ACK 不写） |
| `final_ack_retransmissions` | 完成后因末块重传而重发最终 ACK 的次数 |
| `commits` | 原子提交次数（正常恒为 1） |
| `quota_charged_bytes` | 本会话当前占用共享额度的暂存字节 |
| `sha256` / `error` / 时间戳 | 完成摘要 / 失败原因 / 起止时间 |

---

## 5. 引导版本上传与换版示例（RRQ 配套管理面）

```bash
# 造一个引导文件（示例 2500 字节，非 512 整数倍）
head -c 2500 /dev/urandom > /tmp/boot-v1.bin

curl -sS -X POST http://127.0.0.1:8000/api/versions \
  -F "file=@/tmp/boot-v1.bin;type=application/octet-stream" \
  -F "version_id=boot-v1" -F "tftp_name=boot.bin" \
  -F "note=first boot image" -F "activate=true" | python3 -m json.tool

./examples/upload.sh /tmp/boot-v1.bin boot-v1 boot.bin true
# 可用 BASE_URL=http://其他地址:8000 覆盖
```

表单字段：`file`（必填，严格小于 16 MiB）、`version_id`（可选，重复 409）、
`tftp_name`（RRQ 匹配名，默认取上传文件名 basename）、`note`、`activate`。

换版与在途钉扎、16 MiB 边界等既有行为见 `tests/verify.py` 与 git 基线 README 的 §4–§5。

## 6. 本地 TFTP 引导下载示例（RRQ）

```bash
python3 examples/tftp_download.py --host 127.0.0.1 --port 69 \
  --name boot.bin --out /tmp/boot-v2.out
cmp /tmp/boot-v2.bin /tmp/boot-v2.out && echo "内容一致"

# 空尾块首个 ACK 丢失注入（boot-v2 恰 2048B => 块5 是空尾）
python3 examples/tftp_download.py --name boot.bin --out /tmp/boot-v2.out \
  --drop-blocks 5 --linger 2

TFTP_NAME=boot.bin OUT=/tmp/boot.out ./examples/tftp_get.sh   # 自动选系统客户端/自带客户端
```

---

## 7. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 本地卷根目录（versions/ 与 logs/orders/） |
| `HTTP_HOST` / `HTTP_PORT` | `0.0.0.0` / `8000` | FastAPI 绑定（容器 CMD 固定 8000） |
| `TFTP_HOST` / `TFTP_PORT` | `0.0.0.0` / `69` | TFTP UDP 绑定（RRQ+WRQ 共用）；非 root 本地调试用高端口如 `16969` |
| `TFTP_TIMEOUT` | `1.0` | RRQ 读方向等待 ACK 超时秒数；超时重发当前块 |
| `TFTP_MAX_RETRIES` | `5` | RRQ 读方向最大重发次数（不含首次）；用尽 failed |
| `MAX_FILE_SIZE` | `16777216` | 引导版本上传硬上限，严格小于（恰好 16 MiB 也 413） |
| `LOG_MAX_LIMIT` | `1048576` | 每笔日志订单 `max_bytes` 的天花板（1 MiB）；API 校验 |
| `LOG_STAGING_QUOTA` | `8388608`（8 MiB） | **并发 WRQ 共用的暂存字节额度**；只计暂存文件已写字节，完成/失败即释放；设为 0 等于受理点全拒 |
| `LOG_IDLE_TIMEOUT` | `20.0` | WRQ 接收侧空闲秒数；超过无 DATA 即清理本笔并置 failed，原单可重传 |

---

## 8. 本地（无 Docker）运行与核对

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 终端 A：启动服务（TFTP 用 16969 避免非 root 绑定 69；日志额度可按需调小）
DATA_DIR=./data TFTP_PORT=16969 HTTP_PORT=18000 \
LOG_STAGING_QUOTA=8388608 LOG_IDLE_TIMEOUT=20 \
  python3 -m app

# 终端 B：两套端到端核对（脚本自启隔离服务、自动选空闲端口与临时目录）
python3 tests/verify.py         # 引导 RRQ 基线：59 项
python3 tests/verify_logs.py    # 日志 WRQ 新功能：94 项
```

容器内也可直接跑：

```bash
docker compose exec tftp-boot-server python tests/verify.py
docker compose exec tftp-boot-server python tests/verify_logs.py
```

`tests/verify_logs.py` 自启三个隔离服务（主服务额度 256 KiB/空闲 15s；
额度服务额度 1536B/空闲 8s；超时服务空闲 0.5s），覆盖 L0–L9 共 **94 项断言**：

- L0 API 校验（400/201/409/404/409、专用文件名、额度快照）；
- L1 3000B/2048B/512B/0B 正常 WRQ、空尾块、API 取回、sha256、落盘布局、传输详情；
- L2 末块 ACK 丢失（空尾块与 472B 短末块两种）幂等恢复 + “ACK 到达时 API 已可取回”顺序证明；
- L3 中间重复 DATA 不重复写；同单异地址拒绝(code=2)、同地址重复 WRQ 重发 ACK0；
- L4 超 `max_bytes` → code=2、failed、清暂存、释放额度、原单按 512B 重传成功；
- L5 空闲超时 → 清理 + failed + 释放 + 原单 1000B 重传；
- L6 共享额度：收块超额 code=3、受理额度满 code=3、竞争中他单不受影响、完成/失败释放、被拒单重传；
- L7 4 笔并发（3000/2048/512/1234B）全成功；一笔超限失败与 RRQ 下载、HTTP 版本上传并发互不影响；
- L8 同卷同端口重启：订单/日志恢复可取回、已完成单 WRQ 被 code=6 拒绝且内容不变、无残留 staging、
  `examples/log_order.sh` 子进程端到端通过、重启后 RRQ 正常；
- L9 白盒注入写块 OSError 与提交 OSError：两类写盘失败均清理/释放/回 ERROR code=3，
  9a 原单随后真实重传成功。

---

## 9. 实测结果（本交付沙箱，Python 3.11.2）

依赖按 `requirements.txt` 安装（fastapi 0.115.6 / uvicorn[standard] 0.34.0 /
python-multipart 0.0.20，另用 PyYAML 校验 Compose）。

- **`python3 tests/verify_logs.py`：94/94 通过，退出码 0**；连续多轮运行稳定（单轮约 4.6s），
  分别用 venv 解释器与系统 `python3`（用户站点安装同版本依赖）各跑通一次。
  关键确定性计数（取自断言与服务日志）：
  - 并发：4 个线程各持独立 UDP 套接字上传 3000/2048/512/1234B 四单，全部 `completed`，
    API 取回逐字节一致；结束后 `/api/log-quota` 恒为 `used_bytes=0, active_receives=0`。
  - 超限：`max_bytes=512` 的单上传 2048B，块1（512B，恰好不超限）写入后，块2 被
    `max_bytes` 闸门拒绝，客户端收到 `ERROR code=2`；订单 `failed`、`log.staging` 删除、
    额度释放；同一 `order_id/filename` 改传恰好 512B（块1满+块2空尾）后 completed 且取回一致。
  - 额度：`LOG_STAGING_QUOTA=1536` 下，持单 HA 占 1024B（停在空尾前）时 HB 受理通过、
    块1 512B 后额度恰满，块2 收到 `ERROR code=3` 并释放其 512B（HA 仍占 1024 不受影响）；
    HA 补发空尾完成后额度归零，HB 原单重传 333B 成功。另一持单 HE 占满 1536B 时，
    新单 QF 的 WRQ 在**受理点**即收到 `ERROR code=3`，订单保持 `pending`。
  - 末块确认丢失：2048B 单丢弃空尾块(块5)首个 ACK → 客户端重传块5，服务端
    `final_ack_retransmissions=1` 重发 ACK5、`commits=1`、size=2048；
    1500B 单丢弃短末块(块3, 472B)首个 ACK → 重传后 `duplicate_data_blocks≥1`、
    size 仍 1500、sha256 与原文相同（未二次写入）。顺序性探针在首个末 ACK 到达客户端的
    回调内 HTTP 拉取 `/content`，得到完整原文（证明最后 ACK 晚于提交与 API 可见）。
  - 超时：`LOG_IDLE_TIMEOUT=0.5` 的服务上，WRQ+块1 后静默，约 0.5–1s 订单 failed
    （原因含“空闲超时”）、暂存删除、额度归零；原单重传 1000B 成功。
  - 重复块/单飞：原始套接字重发中间块1，服务端重发 ACK1 且最终 1200B 内容正确
    （`duplicate_data_blocks≥1, blocks_written=3`）；同单异地址 WRQ 收 `code=2`；
    同地址重发 WRQ 收到第二个 ACK0。
  - 持久化：停止 uvicorn 线程后以相同 `DATA_DIR`/端口重建服务，全部订单与
    `meta.json` 恢复；2500B survivor 与早先 2048B 日志 API 取回一致；对已完成单
    再 WRQ 收 `code=6`，原内容不变；卷内无 `log.staging` 残留；
    `examples/log_order.sh` 作为子进程对重启后的服务跑通（输出“逐字节一致”）；
    重启后 RRQ 下载激活引导版本 3000B 一致。
  - 写盘失败：白盒注入 `write()→OSError` 与 `commit_completed()→OSError` 各一笔，
    均按失败收尾（订单 failed、暂存清除、额度释放、`ERROR code=3`），9a 原单随后真实重传成功。
- **`python3 tests/verify.py`：59/59 通过，退出码 0**（本次新增代码后复跑，无回归；
  同样分别用 venv 与系统 python 跑通）。
- **示例实跑**：以与 Dockerfile 相同的 `python -m app`（uvicorn）命令启动真实进程，
  `examples/log_order.sh` 完成“建单→WRQ→API 取回 cmp”；`DROP_FINAL_ACK=1` 路径
  手工实测 1500B 日志末 ACK 丢失恢复，服务端日志与统计符合预期；`tftp_upload.py --help`、
  `log_order.sh` `bash -n`、`docker-compose.yml` YAML 解析均通过。
- **基线第三方客户端记录（沿用基线交付环境，本沙箱未重装）**：tftp-hpa 5.2 与
  BusyBox 1.35 的 `get` 下载与本服务 RRQ 互通、内容一致（见 git 基线 README §8）。

## 10. 已实现 / 已验证 / 未完成

**已实现**

- 日志回传全链路：`POST/GET /api/log-orders`、`GET /api/log-orders/{id}`、
  `GET /api/log-orders/{id}/content`、`GET /api/log-quota`（JSON 建单、1 MiB 上限校验、
  400/404/409 语义、只读取回）。
- 同一 UDP 套接字上的 RFC1350 子集 WRQ 接收：ACK0 起手、512 块停等、重复块幂等补 ACK、
  单飞约束（订单级 + 地址级）、0 字节/整块空尾语义、提交后才发最后 ACK、末块重传幂等确认。
- 共享暂存额度 `StagingQuota`（受理 + 收块两道拒绝、按块记账、终态恰好释放一次）、
  每单 `max_bytes` 收块强制、空闲看门狗超时清理。
- 持久化与不可变：订单 meta 原子写、日志 fsync+原子 rename、启动扫描恢复与残留暂存清理、
  已完成单 WRQ code=6 拒绝；命名卷 `/data` 布局。
- 失败隔离与统一收尾（超时/超限/额度/写盘/客户端 ERROR/取代），写会话进入统一传输注册表，
  `/api/transfers` 可查写单实时统计。
- 配置项与 Compose/Dockerfile 适配；零依赖 WRQ 客户端（丢 ACK 注入）与一键 shell 示例；
  94 项新核对脚本；本 README。

**已验证（在本交付沙箱内实际执行）**

- `tests/verify_logs.py` 94/94、`tests/verify.py` 59/59，均退出码 0，多轮/双解释器稳定；
  覆盖任务点名的并发接收、超限、末块确认丢失，并额外覆盖额度两类拒绝、超时、写盘失败注入、
  重复 DATA、单飞、重启持久化与示例脚本。
- 真实 uvicorn 进程 + 随仓库示例脚本手工端到端跑通（含丢末 ACK 注入）。
- `docker-compose.yml` 通过 YAML 结构/环境变量解析；所有 Python 文件字节编译通过。

**未完成 / 环境限制（需在有 Docker 的环境做最后一步）**

- 本沙箱**没有 Docker 引擎**（无 `docker`/`docker-compose` CLI、无 `/var/run/docker.sock`，
  当前虽在容器内但无宿主 Docker 套接字，也无 root 安装权限），因此未能实际执行
  `docker compose up -d --build` 与容器内两套 `tests/verify*.py`。Dockerfile 仅使用标准
  `python:3.11-slim-bookworm` + 已在本机 Python 3.11 实际安装验证的锁定依赖，且新增功能
  无第三方依赖；请在交付环境执行：
  ```bash
  docker compose up -d --build
  docker compose exec tftp-boot-server python tests/verify.py
  docker compose exec tftp-boot-server python tests/verify_logs.py
  ```
- 本沙箱无 `tftp`/`busybox` 可执行文件，WRQ 方向未在本机用第三方标准客户端复测
  （协议由仓库自带标准库客户端按 RFC1350 验证；RRQ 方向的 tftp-hpa/BusyBox 互通为基线
  环境记录）。建议交付环境用 `tftp`/`busybox tftp -p` 对一个 `logs/<id>.log` 单做一次
  真实 PUT 冒烟。
- 传输/订单的**实时会话统计**仍主要在进程内存（订单与完成日志已持久化；`failed` 订单
  meta 也落盘，但历史 `wt-*` 会话明细重启后清空）。如需长期审计可后续加 JSONL/SQLite。
- TFTP 仍只实现 RFC 1350 octet + 固定 512 块；不协商 RFC 2347 选项（`tsize/blksize`
  被解析但忽略）。日志单上限由 API 显式填写，不依赖客户端 `tsize`。
- 未加鉴权/TLS/多 worker 水平扩展；单进程单事件循环（TFTP 与 API 同循环，块写 ≤512B、
  提交为小文件原子操作）。生产部署请置于可信装机网络或反向代理/防火墙之后；
  `POST /api/log-orders` 与 `/content` 当前无认证，如需跨网段使用应在网关层加鉴权。
- 日志与版本一样只增不删（刻意保留以支持重传/审计/回溯）；卷容量需自行规划，
  共享暂存额度只约束在途暂存，已完成日志占用由卷容量与 `LOG_MAX_LIMIT`（单本 ≤1 MiB）约束。
