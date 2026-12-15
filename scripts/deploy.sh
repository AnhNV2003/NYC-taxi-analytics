#!/usr/bin/env bash
# M9: triển khai vai trò trên máy hiện tại. Chạy từ thư mục repo trên máy đích.
#   scripts/deploy.sh up|down|status|drain <vai-trò...>
# Đọc .env (mật khẩu) và .env.cluster (địa chỉ cụm; đổi bằng CLUSTER_ENV=...).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
ORDER=(silo kafka elasticsearch kibana spark airflow simulator crawler stream alerts forecast serving)
CLUSTER_ENV="${CLUSTER_ENV:-$ROOT/.env.cluster}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-600}"
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-1800}"

log() { printf '%s [deploy] %s\n' "$(date '+%H:%M:%S')" "$*"; }
die() { log "LỖI: $*"; exit 1; }

usage() {
  echo "Dùng: $0 up|down|status|drain <vai-trò...>  (vai trò: ${ORDER[*]})" >&2
  exit 2
}

[[ $# -ge 2 ]] || usage
ACTION="$1"
shift
[[ -f "$CLUSTER_ENV" ]] || die "không thấy $CLUSTER_ENV"
CLUSTER_ENV="$(cd "$(dirname "$CLUSTER_ENV")" && pwd)/$(basename "$CLUSTER_ENV")"
export CLUSTER_ENV_FILE="$CLUSTER_ENV"

# Biến từ .env.cluster cho chính script (đè .env)
set -a
[[ -f .env ]] && . ./.env
. "$CLUSTER_ENV"
set +a

ENV_ARGS=()
[[ -f .env ]] && ENV_ARGS+=(--env-file .env)
ENV_ARGS+=(--env-file "$CLUSTER_ENV")
COMPOSE_FILES=(-f docker/cluster/compose.roles.yaml)
# file override tuỳ chọn (test cụm cô lập), cách nhau dấu ':'
if [[ -n "${CLUSTER_COMPOSE_OVERRIDE:-}" ]]; then
  IFS=: read -ra extra <<<"$CLUSTER_COMPOSE_OVERRIDE"
  for f in "${extra[@]}"; do COMPOSE_FILES+=(-f "$f"); done
fi
compose() { docker compose "${ENV_ARGS[@]}" "${COMPOSE_FILES[@]}" "$@"; }
KAFKA_TOPICS="${KAFKA_TOPICS:-raw.curb.api raw.cmt.files raw.mh.push raw.portal.html raw.dlq}"
DRAINED_FLAG="$ROOT/.kafka-drained-${KAFKA_NODE_ID:-0}"

# Service chính của từng vai trò
services() {
  case "$1" in
    spark) echo spark-worker ;;
    airflow) echo spark-master airflow ;;
    serving) echo api ;;
    *) echo "$1" ;;
  esac
}

# Sắp vai trò theo thứ tự phụ thuộc; vai trò lạ thì dừng
ordered() {
  local role want
  for role in "${ORDER[@]}"; do
    for want in "$@"; do
      if [[ "$role" == "$want" ]]; then
        echo "$role"
        break
      fi
    done
  done
}

for want in "$@"; do
  [[ " ${ORDER[*]} " == *" $want "* ]] || die "vai trò không hợp lệ: $want"
done
mapfile -t ROLES < <(ordered "$@")

container_state() {
  # in: running|stopped|unhealthy <chi tiết>
  local id state health
  id="$(compose ps -a -q "$1" 2>/dev/null | head -n1 || true)"
  if [[ -z "$id" ]]; then
    echo "stopped không có container"
    return
  fi
  state="$(docker inspect -f '{{.State.Status}}' "$id")"
  health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$id")"
  if [[ "$state" != running ]]; then
    echo "stopped $state"
  elif [[ -n "$health" && "$health" != healthy ]]; then
    echo "unhealthy $health"
  else
    echo "running ${health:-up}"
  fi
}

do_up() {
  local role
  for role in "${ROLES[@]}"; do
    log "bật $role"
    # shellcheck disable=SC2046
    compose --profile "$role" up -d --wait --wait-timeout "$WAIT_TIMEOUT" $(services "$role") \
      || die "$role không healthy sau ${WAIT_TIMEOUT}s"
    case "$role" in
      silo) compose --profile silo up --no-deps silo-init || die "tạo bucket lỗi" ;;
      kafka)
        rm -f "$DRAINED_FLAG"
        kafka_ops join || die "không vào được quorum KRaft"
        kafka_ops rebalance || die "cân bằng partition Kafka lỗi"
        ;;
    esac
    log "$role OK"
  done
}

do_down() {
  local i role
  for ((i = ${#ROLES[@]} - 1; i >= 0; i--)); do
    role="${ROLES[i]}"
    log "tắt $role"
    # shellcheck disable=SC2046
    compose --profile "$role" stop $(services "$role")
    # shellcheck disable=SC2046
    compose --profile "$role" rm -f $(services "$role") >/dev/null
    [[ "$role" == kafka ]] && kafka_forget
  done
  log "đã tắt: ${ROLES[*]}"
}

do_status() {
  local role svc state detail worst details
  for role in "${ROLES[@]}"; do
    worst=running
    details=()
    for svc in $(services "$role"); do
      read -r state detail < <(container_state "$svc")
      details+=("$svc=$detail")
      if [[ "$state" == stopped ]]; then
        worst=stopped
      elif [[ "$state" == unhealthy && "$worst" == running ]]; then
        worst=unhealthy
      fi
    done
    printf '{"role":"%s","state":"%s","detail":"%s"}\n' "$role" "$worst" "${details[*]}"
  done
}

wait_until() {
  # wait_until <mô tả> <lệnh...>: thử mỗi 5s tới DRAIN_TIMEOUT
  local what="$1" deadline=$((SECONDS + DRAIN_TIMEOUT))
  shift
  until "$@"; do
    ((SECONDS < deadline)) || return 1
    log "chờ $what"
    sleep 5
  done
}

es_local() { curl -fsS -H 'Content-Type: application/json' "http://${NODE_ADDRESS}:9200$1" "${@:2}"; }

es_empty() {
  local n
  n="$(es_local "/_cat/shards?h=node" | grep -cx "$ES_NODE_NAME" || true)"
  log "còn $n shard trên $ES_NODE_NAME"
  [[ "$n" == 0 ]]
}

drain_es() {
  local nodes
  [[ -n "${ES_NODE_NAME:-}" ]] || die "thiếu ES_NODE_NAME"
  nodes="$(es_local "/_cat/nodes?h=name" | wc -l)"
  ((nodes > 1)) || die "chỉ còn 1 node Elasticsearch, không rút được"
  log "loại $ES_NODE_NAME khỏi phân bổ shard"
  es_local /_cluster/settings -X PUT \
    -d "{\"persistent\":{\"cluster.routing.allocation.exclude._name\":\"$ES_NODE_NAME\"}}" >/dev/null
  # bỏ quyền bầu master để cụm còn lại giữ quorum
  es_local "/_cluster/voting_config_exclusions?node_names=$ES_NODE_NAME" -X POST >/dev/null
  wait_until "shard rời $ES_NODE_NAME" es_empty || die "hết giờ chờ chuyển shard"
}

# kafka_ops <lệnh...>: chạy scripts/kafka_ops.sh trong container kafka
kafka_ops() {
  compose --profile kafka exec -T \
    -e RF_TARGET="${KAFKA_RF_TARGET:-3}" -e MIN_ISR="${KAFKA_MIN_ISR_TARGET:-2}" \
    -e TOPICS="$KAFKA_TOPICS" -e PARTITIONS="${KAFKA_PARTITIONS:-3}" -e TIMEOUT="$DRAIN_TIMEOUT" \
    kafka bash -s -- "$@" <scripts/kafka_ops.sh
}

drain_kafka() {
  [[ -n "${KAFKA_NODE_ID:-}" ]] || die "thiếu KAFKA_NODE_ID"
  log "rút broker $KAFKA_NODE_ID: chuyển partition sang broker khác"
  kafka_ops rebalance "$KAFKA_NODE_ID" || die "không chuyển được partition khỏi broker $KAFKA_NODE_ID"
  kafka_ops leave "$KAFKA_NODE_ID" "$KAFKA_CONTROLLERS" || die "không rút được khỏi quorum KRaft"
  echo "$KAFKA_NODE_ID" >"$DRAINED_FLAG"
  log "broker $KAFKA_NODE_ID đã rỗng, có thể down kafka"
}

# Sau down: broker đã drain thì huỷ đăng ký và xoá volume (id cũ không dùng lại)
kafka_forget() {
  local others project volume
  [[ -f "$DRAINED_FLAG" ]] || return 0
  others="$(tr ',' '\n' <<<"$KAFKA_BOOTSTRAP" | grep -vx "${NODE_ADDRESS}:9092" | grep -vx "\[${NODE_ADDRESS}\]:9092" | paste -sd, -)"
  if [[ -n "$others" ]]; then
    compose --profile kafka run --rm --no-deps -T --entrypoint /opt/kafka/bin/kafka-cluster.sh \
      -e KAFKA_HEAP_OPTS=-Xmx128m kafka unregister --bootstrap-server "$others" --id "$KAFKA_NODE_ID" \
      && log "đã huỷ đăng ký broker $KAFKA_NODE_ID" \
      || log "CẢNH BÁO: chưa huỷ đăng ký được broker $KAFKA_NODE_ID (vô hại, broker ở trạng thái fenced)"
  fi
  project="$(compose config 2>/dev/null | sed -n '1s/^name: //p')"
  volume="$(docker volume ls -q --filter "label=com.docker.compose.project=$project" \
    --filter label=com.docker.compose.volume=kafka-data)"
  [[ -n "$volume" ]] && docker volume rm "$volume" >/dev/null && log "đã xoá volume $volume"
  rm -f "$DRAINED_FLAG"
}

drain_spark() {
  local id
  id="$(compose ps -q spark-worker | head -n1)"
  [[ -n "$id" ]] || { log "spark-worker không chạy"; return 0; }
  log "decommission worker (không nhận executor mới)"
  docker kill --signal=PWR "$id" >/dev/null
  executors_gone() {
    local n
    n="$(docker exec "$id" sh -c "grep -ls '[C]oarseGrainedExecutorBackend' /proc/[0-9]*/cmdline | wc -l" 2>/dev/null || echo 0)"
    [[ "$n" == 0 ]]
  }
  wait_until "executor trên worker kết thúc" executors_gone || log "hết giờ, dừng worker dù còn executor"
  docker stop "$id" >/dev/null
  log "đã dừng spark-worker"
}

do_drain() {
  local role
  for role in "${ROLES[@]}"; do
    case "$role" in
      elasticsearch) drain_es ;;
      kafka) drain_kafka ;;
      spark) drain_spark ;;
      *) log "$role: không cần drain" ;;
    esac
    log "drain $role OK"
  done
}

command -v docker >/dev/null || die "chưa cài docker"
case "$ACTION" in
  up) do_up ;;
  down) do_down ;;
  status) do_status ;;
  drain) do_drain ;;
  *) usage ;;
esac
