#!/usr/bin/env bash
# Dựng dự án trên một host Linux mới, theo đúng thứ tự; bước nào đã xong thì bỏ qua.
#   scripts/bootstrap.sh              # mọi bước
#   scripts/bootstrap.sh <bước...>    # chỉ các bước chọn, ví dụ: scripts/bootstrap.sh analytics
# Bước: prereq venv env spark vms silo images dataset bronze simstore cluster external
#       batch model analytics demo
# Log từng bước in ra màn hình; chạy lâu (tải 9,7 GB, batch lần đầu) nên dùng nohup.
set -euo pipefail
cd "$(dirname "$0")/.."

ALL=(prereq venv env spark vms silo images dataset bronze simstore cluster external
  snapshot batch model analytics demo)
KEY="${CLUSTER_SSH_KEY:-$HOME/.ssh/taxi_cluster}"
PY=venv/bin/python
APP_IMAGE=nyc-taxi-app:spark-4.3.0

log() { printf '%s [bootstrap] %s\n' "$(date '+%H:%M:%S')" "$*"; }
skip() { log "$1: đã có, bỏ qua"; }
die() { log "LỖI: $*"; exit 1; }

# địa chỉ máy giữ vai trò $1 theo conf/cluster.yaml
role_addr() {
  PYTHONPATH=src "$PY" -m serving.cluster_plan nodes conf/cluster.yaml \
    | awk -v r="$1" '{ n = split($3, a, ","); for (i = 1; i <= n; i++) if (a[i] == r) { print $2; exit } }'
}
node_ssh() {
  ssh -i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile=deploy/known_hosts "ubuntu@$1" "$2"
}
# job Python chạy trên host: địa chỉ Silo/ES/Kafka lấy theo cụm
host_env() {
  set -a
  # shellcheck disable=SC1091
  . ./.env
  # shellcheck disable=SC1091
  . deploy/node1/.env.cluster
  set +a
  export PYTHONPATH=src
}
es() { curl -fsS "http://$(role_addr elasticsearch):9200/$1"; }
silo_has() { host_env; "$PY" -c "
import sys
from pyarrow import fs
from taxi.storage import key, object_store
sys.exit(object_store().get_file_info(key('$1')).type == fs.FileType.NotFound)"; }
airflow() { node_ssh "$(role_addr airflow)" "docker exec nyc-taxi-cluster-airflow-1 airflow $*"; }
env_set() {
  # env_set KEY VALUE: sửa dòng KEY= trong .env, chưa có thì thêm
  if grep -q "^$1=" .env; then sed -i "s|^$1=.*|$1=$2|" .env; else echo "$1=$2" >>.env; fi
}

step_prereq() {
  local miss=() cmd
  for cmd in docker multipass nmcli python3 java curl ssh; do
    command -v "$cmd" >/dev/null || miss+=("$cmd")
  done
  docker compose version >/dev/null 2>&1 || miss+=("docker compose v2")
  ((${#miss[@]} == 0)) || die "thiếu: ${miss[*]}"
  python3 -c 'import sys; sys.exit(sys.version_info < (3, 12))' || die "cần Python >= 3.12"
  local mem cpu disk
  mem=$(awk '/MemTotal/ {print int($2 / 1048576)}' /proc/meminfo)
  cpu=$(nproc)
  disk=$(df -BG --output=avail . | tail -1 | tr -dc 0-9)
  log "host: $cpu CPU, $mem GB RAM, trống $disk GB"
  # 3 VM dùng 12 vCPU + 19 GB; host cần thêm chỗ cho Silo và job Python
  ((mem >= 28)) || log "CẢNH BÁO: RAM < 28 GB, job trên host có thể thiếu RAM"
  ((cpu >= 12)) || log "CẢNH BÁO: < 12 CPU, VM sẽ tranh CPU với host"
  ((disk >= 150)) || log "CẢNH BÁO: đĩa trống < 150 GB (dataset 10 GB, Silo ~25 GB, VM 110 GB)"
}

step_venv() {
  if [[ -x "$PY" ]] && "$PY" -c 'import pyspark, lightgbm, elasticsearch' 2>/dev/null; then
    skip venv
    return
  fi
  rm -rf venv
  python3 -m venv venv
  venv/bin/pip install -q --upgrade pip
  venv/bin/pip install -q -r requirements-dev.txt
  log "venv: $("$PY" -V)"
}

step_env() {
  [[ -f .env ]] && { skip .env; return; }
  local pw
  cp .env.example .env
  chmod 600 .env
  pw=$("$PY" -c 'import secrets; print(secrets.token_urlsafe(24))')
  env_set MINIO_ROOT_PASSWORD "$pw"
  env_set MINIO_SECRET_KEY "$pw"
  env_set KIBANA_ENCRYPTION_KEY "$("$PY" -c 'import secrets; print(secrets.token_hex(24))')"
  env_set SIM_API_KEY "$("$PY" -c 'import secrets; print(secrets.token_urlsafe(24))')"
  # giá trị cho cụm: 20% đầu phát lại tới hết 10/2023 ở tốc độ 40x
  env_set SIM_END 2023-11-01
  env_set SIM_SPEEDUP 40
  env_set BATCH_LATENESS 0
  env_set SILO_BIND_HOST 10.13.31.1
  log ".env: đã tạo, mật khẩu sinh ngẫu nhiên"
}

step_spark() {
  mkdir -p .spark
  if [[ -f .spark/spark-defaults.conf ]]; then
    skip "cấu hình Spark"
  else
    "$PY" scripts/spark_cluster.py init --config .spark/spark-defaults.conf
    log "Spark: đã sinh secret RPC + khoá UI"
  fi
  "$PY" scripts/spark_cluster.py fetch-jars --output .spark/jars
}

step_vms() { bash infra/vm/mkvm.sh; }

step_silo() {
  if curl -fsS -o /dev/null "http://10.13.31.1:9000/minio/health/live" 2>/dev/null; then
    skip Silo
    return
  fi
  local dc=(docker compose --env-file .env -f docker/compose.dev.yaml)
  "${dc[@]}" up -d --wait silo
  "${dc[@]}" up silo-init
}

step_images() {
  local host address roles
  while read -r host address roles; do
    if node_ssh "$address" "docker image inspect $APP_IMAGE >/dev/null 2>&1" </dev/null; then
      skip "image trên $host"
      continue
    fi
    if ! docker image inspect "$APP_IMAGE" >/dev/null 2>&1; then
      log "build $APP_IMAGE trên host"
      docker build -q -f docker/app/Dockerfile -t nyc-taxi-app:dev -t "$APP_IMAGE" .
    fi
    log "$host: nạp image"
    docker save nyc-taxi-app:dev "$APP_IMAGE" | node_ssh "$address" "docker load -q"
  done < <(PYTHONPATH=src "$PY" -m serving.cluster_plan nodes conf/cluster.yaml)
}

step_dataset() {
  host_env
  "$PY" src/download_reference_data.py
  # file đã tải đủ thì bỏ qua; exit 1 khi còn file lỗi -> chạy lại bước này
  "$PY" src/install_dataset.py
}

step_bronze() {
  host_env
  "$PY" -m taxi.jobs.upload_bronze
}

step_simstore() {
  local sim end
  sim=$(role_addr simulator)
  end=$(node_ssh "$sim" "cat nyc-taxi-analytics/dataset/sim_store/manifest.json 2>/dev/null" \
    | "$PY" -c 'import json, sys; print(json.load(sys.stdin)["end"][:10])' 2>/dev/null || true)
  host_env
  if [[ -n "$end" && ! "$end" < "$SIM_END" ]]; then
    skip "kho simulator trên node ($end)"
  else
    log "build kho simulator $SIM_START -> $SIM_END"
    "$PY" -m simulator.build
    # chỉ đẩy bản vừa build: kho trên host có thể cũ hơn kho trên node
    "$PY" -m simulator.build --upload
  fi
}

step_cluster() {
  bash scripts/cluster.sh render
  bash scripts/cluster.sh push all
  bash scripts/cluster.sh up all
}

step_external() {
  host_env
  if silo_has reference/weather_hourly; then skip "thời tiết, ngày lễ"; else
    "$PY" -m taxi.jobs.x1_external
  fi
  if es zones/_count >/dev/null 2>&1; then skip "zone"; else "$PY" -m taxi.jobs.x2_zones; fi
}

step_snapshot() {
  host_env
  # repo + SLM hằng đêm. Cụm cũ còn chạy và ghi cùng repo thì đặt ES_SNAPSHOT_READONLY=1
  # (Elastic: chỉ một cụm được ghi một repository)
  "$PY" -m taxi.jobs.es_snapshot setup ${ES_SNAPSHOT_READONLY:+--readonly}
  if es lambda-state/_doc/zone-demand >/dev/null 2>&1; then
    skip "dữ liệu ES"
    return
  fi
  if grep -q ' SUCCESS ' <<<"$("$PY" -m taxi.jobs.es_snapshot list)"; then
    # khôi phục thay cho chạy lại batch/analytics; Kibana nạp lại saved objects sau khi restore
    "$PY" -m taxi.jobs.es_snapshot restore
    node_ssh "$(role_addr kibana)" "docker restart nyc-taxi-cluster-kibana-1" >/dev/null
  else
    log "chưa có snapshot trên Silo, dựng ES bằng batch"
  fi
}

step_batch() {
  if es lambda-state/_doc/zone-demand >/dev/null 2>&1; then
    skip "batch view (lambda-state)"
    return
  fi
  host_env
  local run state
  run="bootstrap-$(date +%Y%m%d%H%M%S)"
  # lần đầu: toàn bộ lịch sử tới SIM_START (B1 -> DC6 -> B3 -> O3 -> O4) trên Spark của cụm
  airflow dags unpause lambda_recompute >/dev/null
  airflow dags trigger lambda_recompute --run-id "$run" \
    --conf "'{\"cutoff\": \"${SIM_START}T00:00:00\"}'" >/dev/null
  log "batch $run đã chạy, chờ xong (lần đầu có thể vài giờ)"
  while :; do
    sleep 120
    state=$(airflow dags list-runs lambda_recompute -o plain 2>/dev/null | awk -v r="$run" '$2 == r {print $3}')
    log "batch: ${state:-?}"
    [[ "$state" == success ]] && break
    [[ "$state" == failed ]] && die "batch $run lỗi, xem log task trong Airflow"
  done
  airflow dags pause lambda_recompute >/dev/null
}

step_model() {
  if silo_has models/current.json; then skip "model A2"; return; fi
  host_env
  silo_has ml/demand_zone_hour/_meta.json || "$PY" -m taxi.jobs.dc7_demand
  "$PY" -m taxi.jobs.ml_train --model lightgbm --until "$SIM_START"
}

step_analytics() {
  host_env
  # bảng phân tích trên gold: chỉ tính khi chưa có (EDA dùng Spark local, chạy lâu)
  if ! silo_has gold/eda/thresholds; then
    # K0 chỉ vẽ profile tháng cuối của phần lịch sử
    "$PY" -m taxi.eda.profile --start 2023-08 --end 2023-08 --publish
    "$PY" -m taxi.eda.scan --start "${HISTORICAL_START:0:7}" --end 2026-09
    "$PY" -m taxi.eda.summarize
  fi
  if ! silo_has gold/a1_monthly; then
    "$PY" -m taxi.jobs.a1_trend --start "$HISTORICAL_START" --end "$SIM_START"
    "$PY" -m taxi.jobs.a5_anomalies --start "$HISTORICAL_START" --end "$SIM_START"
  fi
  silo_has gold/a7_policy_did || "$PY" -m taxi.jobs.a7_policy
  silo_has gold/a9_earnings_ci || "$PY" -m taxi.jobs.a9_earnings
  # đẩy gold lên ES (index đã có thì bỏ qua) rồi nạp dashboard
  "$PY" -m taxi.jobs.republish
  "$PY" scripts/kibana_sync.py import --url "http://$(role_addr kibana):5601"
}

step_demo() { bash scripts/demo.sh up; }

steps=("$@")
((${#steps[@]})) || steps=("${ALL[@]}")
for s in "${steps[@]}"; do
  [[ " ${ALL[*]} " == *" $s "* ]] || die "không có bước $s (có: ${ALL[*]})"
done
for s in "${steps[@]}"; do
  log "== $s"
  "step_$s"
done
log "xong: ${steps[*]}"
