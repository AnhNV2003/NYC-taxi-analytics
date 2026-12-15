#!/usr/bin/env bash
# Test tích hợp quorum Kafka động trên 1 máy: 3 "máy" = 3 compose project trên mạng docker riêng.
# Chạy thật deploy.sh up/drain/down + .env.cluster từ render_env, đo mất message khi gỡ broker.
#   scripts/test_kafka_dynamic.sh   (cần docker; mỗi broker heap 512m, giới hạn 768m)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON="${PYTHON:-python3}"
NET=kdyn-test-net
SUBNET=172.31.250.0/24
PREFIX=kdyn-test
IMAGE="${KAFKA_IMAGE:-apache/kafka:4.4.0}"
TOPIC=raw.curb.api
WORK="$(mktemp -d)"
N1="${N1:-3000}"
N2="${N2:-6000}"

log() { printf '%s [test] %s\n' "$(date '+%H:%M:%S')" "$*"; }
fail() { log "THẤT BẠI: $*"; exit 1; }

avail="$(free -g | awk '/^Mem:/ {print $7}')"
((avail >= 4)) || fail "chỉ còn ${avail}G RAM khả dụng (< 4G)"

cat >"$WORK/override.yaml" <<'EOF'
services:
  kafka:
    ports: !reset []
    mem_limit: 768m
    environment:
      KAFKA_HEAP_OPTS: -Xmx512m -Xms256m
    networks:
      kdyn:
        ipv4_address: ${NODE_ADDRESS}
networks:
  kdyn:
    external: true
    name: kdyn-test-net
EOF

addr() { echo "172.31.250.1$1"; }

# render <node> <id:deployed ...>: ghi .env.cluster của <node> cho tập máy đang có
render() {
  local self="$1"
  shift
  PYTHONPATH=src "$PYTHON" - "$self" "$@" >"$WORK/k$self.env" <<'EOF'
import sys
from serving.cluster_plan import render_env
self_id = int(sys.argv[1])
nodes = []
for spec in sys.argv[2:]:
    i, deployed = spec.split(":")
    nodes.append({"id": i, "hostname": f"k{i}", "address": f"172.31.250.1{i}",
                  "roles": ["kafka"], "kafka_node_id": int(i), "deployed": deployed == "1"})
print(render_env(nodes, next(n for n in nodes if n["kafka_node_id"] == self_id)), end="")
EOF
}

deploy() {
  # deploy <node> <hành động>; biến bắt buộc của vai trò khác chỉ để compose nội suy được
  MINIO_ROOT_USER=x MINIO_ROOT_PASSWORD=x KIBANA_ENCRYPTION_KEY=x COMPOSE_PROJECT_NAME="$PREFIX-$1" CLUSTER_ENV="$WORK/k$1.env" \
    CLUSTER_COMPOSE_OVERRIDE="$WORK/override.yaml" WAIT_TIMEOUT=240 DRAIN_TIMEOUT=600 \
    bash scripts/deploy.sh "$2" kafka
}

tool() { docker run --rm -i --network "$NET" -m 384m -e KAFKA_HEAP_OPTS=-Xmx256m "$IMAGE" "$@"; }

kexec() { docker exec -e KAFKA_HEAP_OPTS=-Xmx128m "$PREFIX-$1-kafka-1" "${@:2}"; }

report() {
  # report <node>: trạng thái quorum + partition
  log "quorum nhìn từ k$1:"
  kexec "$1" /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 \
    describe --replication 2>/dev/null | sed 's/^/    /'
  kexec "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe \
    --topic "$TOPIC" 2>/dev/null | sed 's/^/    /'
}

voters() {
  kexec "$1" /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 \
    describe --status 2>/dev/null | sed -n 's/^CurrentVoters:[[:space:]]*//p' \
    | grep -o '"id": *[0-9]*' | grep -o '[0-9]*$' | sort -n | paste -sd, -
}

# assert_rf <node> <rf>: mọi partition project có đúng rf replica và ISR đủ
assert_rf() {
  local out bad
  out="$(kexec "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe \
    --topic "$TOPIC" 2>/dev/null | grep 'Partition:')"
  bad="$(awk -v rf="$2" '{for(i=1;i<=NF;i++){if($i=="Replicas:")r=$(i+1); if($i=="Isr:")s=$(i+1)}
    if (split(r,a,",")!=rf || split(s,b,",")!=rf) print}' <<<"$out")"
  [[ -z "$bad" ]] || fail "partition chưa đạt RF/ISR $2: $bad"
}

produce() {
  # produce <prefix> <số msg> <throughput> <file>
  tool /opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server "$BOOT" --topic "$TOPIC" \
    --max-messages "$2" --throughput "$3" --repeating-keys 100 --acks -1 --value-prefix "$1" \
    >"$4" 2>/dev/null || true
}

cleanup() {
  local code=$?
  if ((code != 0)); then
    for c in $(docker ps -aq --filter "name=$PREFIX-"); do
      log "log $(docker inspect -f '{{.Name}}' "$c"):"
      docker logs --tail 30 "$c" 2>&1 | sed 's/^/    /'
    done
  fi
  log "dọn dẹp"
  for n in 1 2 3; do
    MINIO_ROOT_USER=x MINIO_ROOT_PASSWORD=x KIBANA_ENCRYPTION_KEY=x \
      docker compose -p "$PREFIX-$n" -f docker/cluster/compose.roles.yaml -f "$WORK/override.yaml" \
      --profile kafka down -v --remove-orphans >/dev/null 2>&1 || true
  done
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -f "$ROOT"/.kafka-drained-*
  rm -rf "$WORK"
}
trap cleanup EXIT

docker network create --subnet "$SUBNET" "$NET" >/dev/null

log "== bước 1: k1 standalone"
render 1 1:0
deploy 1 up
BOOT="$(addr 1):9092"
[[ "$(voters 1)" == 1 ]] || fail "voter sau bước 1: $(voters 1)"
produce 1 "$N1" -1 "$WORK/p1.log"
log "đã gửi $(grep -c producer_send_success "$WORK/p1.log") / $N1 message (acks=all)"

log "== bước 2: thêm k2"
render 2 1:1 2:0
deploy 2 up
render 1 1:1 2:1
deploy 1 up
[[ "$(voters 1)" == 1,2 ]] || fail "voter sau bước 2: $(voters 1)"
assert_rf 1 2

log "== bước 3: thêm k3"
render 3 1:1 2:1 3:0
deploy 3 up
for n in 1 2; do
  render "$n" 1:1 2:1 3:1
  deploy "$n" up
done
[[ "$(voters 1)" == 1,2,3 ]] || fail "voter sau bước 3: $(voters 1)"
assert_rf 1 3
report 1
BOOT="$(addr 1):9092,$(addr 2):9092,$(addr 3):9092"

log "== bước 4: vừa gửi vừa drain + gỡ k2"
produce 2 "$N2" 150 "$WORK/p2.log" &
PRODUCER=$!
sleep 8
deploy 2 drain
deploy 2 down
for n in 1 3; do
  render "$n" 1:1 3:1
  deploy "$n" up
done
wait "$PRODUCER"
ok2="$(grep -c producer_send_success "$WORK/p2.log" || true)"
err2="$(grep -c producer_send_error "$WORK/p2.log" || true)"
log "pha 2: $ok2 thành công, $err2 lỗi gửi (không ack thì không tính)"
[[ "$(voters 1)" == 1,3 ]] || fail "voter sau bước 4: $(voters 1)"
assert_rf 1 2
[[ -z "$(docker volume ls -q --filter "name=^$PREFIX-2_kafka-data$")" ]] || fail "volume k2 chưa bị xoá"
report 1

log "== bước 5: thêm lại máy ở chỗ k2 với id mới 4 (id 2 không tái dùng)"
render 4 1:1 3:1 4:0
# render() đặt địa chỉ theo id; id 4 dùng IP .12 của k2 đã gỡ
sed -i 's/172\.31\.250\.14/172.31.250.12/g' "$WORK/k4.env"
COMPOSE_PROJECT_NAME="$PREFIX-2" MINIO_ROOT_USER=x MINIO_ROOT_PASSWORD=x KIBANA_ENCRYPTION_KEY=x \
  CLUSTER_ENV="$WORK/k4.env" CLUSTER_COMPOSE_OVERRIDE="$WORK/override.yaml" WAIT_TIMEOUT=240 \
  DRAIN_TIMEOUT=600 bash scripts/deploy.sh up kafka
[[ "$(voters 1)" == 1,3,4 ]] || fail "voter sau bước 5: $(voters 1)"
assert_rf 1 3
report 1

log "== bước 6: đọc lại toàn bộ"
BOOT="$(addr 1):9092,$(addr 3):9092"
tool /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOT" --topic "$TOPIC" \
  --from-beginning --timeout-ms 20000 2>/dev/null | sort -u >"$WORK/consumed.txt" || true
cat "$WORK/p1.log" "$WORK/p2.log" | grep producer_send_success \
  | sed 's/.*"value":"\([^"]*\)".*/\1/' | sort -u >"$WORK/acked.txt"
missing="$(comm -23 "$WORK/acked.txt" "$WORK/consumed.txt" | wc -l)"
log "acked $(wc -l <"$WORK/acked.txt"), đọc được $(wc -l <"$WORK/consumed.txt"), thiếu $missing"
((missing == 0)) || fail "mất $missing message đã ack"

log "== bước 7: quorum cuối"
kexec 3 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status \
  2>/dev/null | sed 's/^/    /'
log "OK: thêm 2 máy, gỡ 1 máy khi đang ghi, thêm lại id mới, không mất message"
