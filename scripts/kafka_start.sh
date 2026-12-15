#!/usr/bin/env bash
# Entrypoint Kafka cụm (KRaft, quorum động KIP-853): sinh cấu hình, format volume lần đầu, chạy broker.
# TAXI_KAFKA_FORMAT=standalone: node kafka đầu tiên, tự làm voter duy nhất.
# Ngược lại: --no-initial-controllers, vào cụm làm observer; deploy.sh mới add-controller.
# directory.id sinh khi format, nằm trong meta.properties trên volume nên ổn định.
set -euo pipefail

DATA="${KAFKA_LOG_DIRS:-/var/lib/kafka/data}"
META="$DATA/meta.properties"
log() { echo "[kafka-start] $*"; }

# Sinh /opt/kafka/config/server.properties từ biến KAFKA_* bằng wrapper của image; bước format
# của wrapper không biết quorum động (báo lỗi thiếu --standalone) nên bỏ qua và tự format bên dưới.
. /etc/kafka/docker/configureDefaults
/opt/kafka/bin/kafka-run-class.sh kafka.docker.KafkaDockerWrapper setup \
  --default-configs-dir /etc/kafka/docker --mounted-configs-dir /mnt/shared/config \
  --final-configs-dir /opt/kafka/config >/dev/null 2>&1 || true
CONF=/opt/kafka/config/server.properties
grep -q "^node.id=$KAFKA_NODE_ID$" "$CONF" || { log "LỖI: không sinh được $CONF"; exit 1; }

if [[ -f "$META" ]]; then
  have="$(sed -n 's/^node.id=//p' "$META")"
  if [[ "$have" != "$KAFKA_NODE_ID" ]]; then
    log "LỖI: volume đã format cho node.id=$have nhưng cấu hình là $KAFKA_NODE_ID; xoá volume kafka-data"
    exit 1
  fi
  log "volume đã format (node.id=$have, $(grep '^directory.id=' "$META"))"
else
  mode="--no-initial-controllers"
  if [[ "${TAXI_KAFKA_FORMAT:-}" == standalone ]]; then
    mode="--standalone"
    # chống split-brain: còn controller khác trả lời thì chỉ vào làm observer
    self="${KAFKA_ADVERTISED_LISTENERS##*CONTROLLER://}"
    IFS=, read -ra peers <<<"$KAFKA_CONTROLLER_QUORUM_BOOTSTRAP_SERVERS"
    for peer in "${peers[@]}"; do
      [[ "$peer" == "$self" ]] && continue
      host="${peer%:*}"
      host="${host#[}"
      host="${host%]}"
      if timeout 3 bash -c "exec 3<>/dev/tcp/$host/${peer##*:}" 2>/dev/null; then
        log "controller $peer đang chạy, bỏ --standalone"
        mode="--no-initial-controllers"
        break
      fi
    done
  fi
  log "format node.id=$KAFKA_NODE_ID $mode"
  KAFKA_HEAP_OPTS="-Xmx256m" /opt/kafka/bin/kafka-storage.sh format \
    -c "$CONF" -t "$CLUSTER_ID" "$mode"
fi

exec /opt/kafka/bin/kafka-server-start.sh "$CONF"
