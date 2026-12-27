#!/usr/bin/env bash
# M9: triển khai vai trò trên máy hiện tại. Chạy từ thư mục repo trên máy đích.
#   scripts/deploy.sh up|down|status <vai-trò...>
# Đọc .env (mật khẩu) và .env.cluster (render từ conf/cluster.yaml; đổi bằng CLUSTER_ENV=...).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
ORDER=(kafka elasticsearch logs kibana spark airflow simulator crawler stream alerts forecast serving)
CLUSTER_ENV="${CLUSTER_ENV:-$ROOT/.env.cluster}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-600}"

log() { printf '%s [deploy] %s\n' "$(date '+%H:%M:%S')" "$*"; }
die() { log "ERROR: $*"; exit 1; }

usage() {
  echo "Usage: $0 up|down|status <role...>  (roles: ${ORDER[*]})" >&2
  exit 2
}

[[ $# -ge 2 ]] || usage
ACTION="$1"
shift
[[ -f "$CLUSTER_ENV" ]] || die "$CLUSTER_ENV not found"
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
compose() { docker compose "${ENV_ARGS[@]}" -f docker/cluster/compose.roles.yaml "$@"; }
KAFKA_TOPICS="${KAFKA_TOPICS:-raw.curb.api raw.cmt.files raw.mh.push raw.portal.html raw.dlq}"

# Service chính của từng vai trò
services() {
  case "$1" in
    spark) echo spark-worker ;;
    airflow) echo spark-master airflow ;;
    serving) echo api ;;
    logs) echo fluent-bit ;;
    *) echo "$1" ;;
  esac
}

for want in "$@"; do
  [[ " ${ORDER[*]} " == *" $want "* ]] || die "invalid role: $want"
done
# Sắp vai trò theo thứ tự phụ thuộc
ROLES=()
for role in "${ORDER[@]}"; do
  [[ " $* " == *" $role "* ]] && ROLES+=("$role")
done

container_state() {
  # in: running|stopped|unhealthy <chi tiết>
  local id state health
  id="$(compose ps -a -q "$1" 2>/dev/null | head -n1 || true)"
  if [[ -z "$id" ]]; then
    echo "stopped no container"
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

# Tạo topic RF đủ (idempotent); chờ đủ broker vì quorum tĩnh cần cả cụm lên
kafka_topics() {
  compose --profile kafka exec -T -e TOPICS="$KAFKA_TOPICS" -e RF="${KAFKA_REPLICATION:-3}" \
    -e ISR="${KAFKA_MIN_ISR:-2}" -e PARTS="${KAFKA_PARTITIONS:-3}" -e TIMEOUT="$WAIT_TIMEOUT" \
    -e KAFKA_HEAP_OPTS=-Xmx128m kafka bash -s <<'SH'
set -euo pipefail
B=/opt/kafka/bin
deadline=$((SECONDS + TIMEOUT))
until n="$($B/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 2>/dev/null | grep -c '(id: ' || true)"; ((n >= RF)); do
  ((SECONDS < deadline)) || { echo "[kafka] only $n/$RF brokers"; exit 1; }
  echo "[kafka] waiting for $RF brokers (now $n)"
  sleep 5
done
for t in $TOPICS; do
  $B/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic "$t" \
    --partitions "$PARTS" --replication-factor "$RF" --config "min.insync.replicas=$ISR" >/dev/null
done
echo "[kafka] topics ready: $TOPICS (RF $RF, min ISR $ISR)"
SH
}

# ILM xoá index log sau 3 ngày + template mapping cho svc-logs-* (idempotent)
log_index() {
  local es="http://${LOG_ES_HOST:-127.0.0.1}:9200" json=(-H 'Content-Type: application/json')
  curl -fsS -X PUT "$es/_ilm/policy/svc-logs" "${json[@]}" -d '{"policy": {"phases": {
    "hot": {"actions": {}},
    "delete": {"min_age": "3d", "actions": {"delete": {}}}}}}' >/dev/null
  curl -fsS -X PUT "$es/_index_template/svc-logs" "${json[@]}" -d '{
    "index_patterns": ["svc-logs-*"],
    "template": {
      "settings": {"index.lifecycle.name": "svc-logs", "number_of_shards": 1},
      "mappings": {"properties": {
        "@timestamp": {"type": "date"}, "log": {"type": "text"},
        "node": {"type": "keyword"}, "service": {"type": "keyword"},
        "container_name": {"type": "keyword"}, "container_id": {"type": "keyword"},
        "source": {"type": "keyword"}}}}}' >/dev/null
}

# Khoá Silo cho repository snapshot S3: ghi keystore trong container rồi nạp lại
# (secure setting reloadable, không cần restart). Container tạo lại thì chạy lại.
es_keystore() {
  local name var
  for name in access_key secret_key; do
    var="MINIO_${name^^}"
    printf '%s' "${!var:?$var is missing in .env}" | compose exec -T elasticsearch \
      bin/elasticsearch-keystore add -x -f -s "s3.client.default.$name"
  done
  grep -q '"failed":0' <<<"$(compose exec -T elasticsearch curl -fsS -X POST \
    'http://127.0.0.1:9200/_nodes/_local/reload_secure_settings?filter_path=_nodes')"
}

do_up() {
  local role
  for role in "${ROLES[@]}"; do
    log "starting $role"
    # shellcheck disable=SC2046
    compose --profile "$role" up -d --wait --wait-timeout "$WAIT_TIMEOUT" $(services "$role") \
      || die "$role not healthy after ${WAIT_TIMEOUT}s"
    if [[ "$role" == kafka ]]; then
      kafka_topics || die "failed to create Kafka topics"
    fi
    if [[ "$role" == elasticsearch ]]; then
      es_keystore || die "failed to load Silo keys into the ES keystore"
    fi
    if [[ "$role" == logs ]]; then
      log_index || die "failed to create the ES log template"
    fi
    log "$role OK"
  done
}

do_down() {
  local i role
  for ((i = ${#ROLES[@]} - 1; i >= 0; i--)); do
    role="${ROLES[i]}"
    log "stopping $role"
    # shellcheck disable=SC2046
    compose --profile "$role" stop $(services "$role")
    # shellcheck disable=SC2046
    compose --profile "$role" rm -f $(services "$role") >/dev/null
  done
  log "stopped: ${ROLES[*]}"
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

command -v docker >/dev/null || die "docker is not installed"
case "$ACTION" in
  up) do_up ;;
  down) do_down ;;
  status) do_status ;;
  *) usage ;;
esac
