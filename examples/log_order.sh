#!/usr/bin/env bash
# 诊断日志回传端到端示例：API 建单 -> 取得本单专用 WRQ 文件名 -> TFTP WRQ 上传 -> API 取回比对。
#
# 用法：
#   ./examples/log_order.sh <本地日志文件> [max_bytes] [note]
#
# 示例：
#   head -c 2048 /dev/urandom > /tmp/diag.log
#   ./examples/log_order.sh /tmp/diag.log 2048 "bare-metal install failure log"
#
# 环境变量：
#   BASE_URL      FastAPI 地址（默认 http://127.0.0.1:8000）
#   TFTP_HOST     TFTP 地址（默认 127.0.0.1）
#   TFTP_PORT     TFTP UDP 端口（Docker Compose 默认 69；本地直跑常用 16969）
#   DROP_FINAL_ACK=1  注入“末块首个 ACK 丢失”，观察客户端重传末块、服务端幂等确认
#
# 说明：
# - max_bytes 是运维填写的本单接收上限，1..1048576（最多 1 MiB）；缺省取文件实际大小。
# - 建单响应里的 filename（形如 logs/lo-xxxxxxxxxxxx.log）就是引导环境 WRQ 要用的专用文件名。
# - 服务端在日志完整落盘且 API 可取回后才发最后 ACK；完成后同一 filename 不可再写。
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
TFTP_HOST="${TFTP_HOST:-127.0.0.1}"
TFTP_PORT="${TFTP_PORT:-69}"
DROP_FINAL_ACK="${DROP_FINAL_ACK:-0}"

FILE="${1:?用法: $0 <log-file> [max_bytes] [note]}"
MAX_BYTES="${2:-}"
NOTE="${3:-log_order.sh example}"

if [[ ! -f "$FILE" ]]; then
  echo "错误：日志文件不存在：$FILE" >&2
  exit 1
fi

SIZE="$(stat -c '%s' "$FILE")"
if [[ -z "$MAX_BYTES" ]]; then
  MAX_BYTES="$SIZE"
fi
if ! [[ "$MAX_BYTES" =~ ^[0-9]+$ ]]; then
  echo "错误：max_bytes 必须是非负整数，收到：$MAX_BYTES" >&2
  exit 2
fi
if (( MAX_BYTES < 1 || MAX_BYTES > 1048576 )); then
  echo "错误：max_bytes=$MAX_BYTES 超出允许范围 1..1048576（最多 1 MiB）" >&2
  exit 2
fi
if (( SIZE > MAX_BYTES )); then
  echo "错误：日志大小 $SIZE > 本单上限 $MAX_BYTES，服务端将在收块时拒绝" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "==> 1) 经 API 创建日志接收单：max_bytes=${MAX_BYTES} note=${NOTE}"
RESP="$(curl -sS --fail-with-body -X POST "${BASE_URL}/api/log-orders" \
  -H 'Content-Type: application/json' \
  --data-binary "$(python3 -c 'import json,sys; print(json.dumps({"max_bytes": int(sys.argv[1]), "note": sys.argv[2]}, ensure_ascii=False))' \
    "$MAX_BYTES" "$NOTE")")"
echo "$RESP" | python3 -m json.tool

OID="$(printf '%s' "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["order"]["id"])')"
NAME="$(printf '%s' "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["order"]["filename"])')"
echo "==> 本单专用文件名：order_id=${OID}  tftp_filename=${NAME}"

echo "==> 2) 通过 TFTP WRQ(octet, 512B 块) 回传 ${FILE}（${SIZE} 字节）到 ${TFTP_HOST}:${TFTP_PORT}"
DROP_ARGS=()
if [[ "$DROP_FINAL_ACK" == "1" ]]; then
  DROP_ARGS=(--drop-final-ack --timeout 0.3 --retries 20)
  echo "    [故障注入] 丢弃末块首个 ACK"
fi
python3 "${SCRIPT_DIR}/tftp_upload.py" \
  --host "${TFTP_HOST}" --port "${TFTP_PORT}" \
  --name "${NAME}" --file "${FILE}" \
  "${DROP_ARGS[@]}"

echo "==> 3) 从 API 取回日志并逐字节比对"
OUT="/tmp/${OID}.log"
curl -sS --fail "${BASE_URL}/api/log-orders/${OID}/content" -o "${OUT}"
if cmp -s "${FILE}" "${OUT}"; then
  echo "✅ API 取回内容与本地日志逐字节一致：${OUT}（${SIZE} 字节）"
else
  echo "❌ 内容不一致：${FILE} vs ${OUT}" >&2
  exit 3
fi

echo "==> 4) 订单最终状态"
curl -sS "${BASE_URL}/api/log-orders/${OID}" | python3 -m json.tool
echo "==> 完成。也可用：curl -OJ ${BASE_URL}/api/log-orders/${OID}/content"
