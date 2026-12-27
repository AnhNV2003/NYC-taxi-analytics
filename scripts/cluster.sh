#!/usr/bin/env bash
# Điều khiển cụm tĩnh từ host theo conf/cluster.yaml (render, đẩy code, bật/tắt vai trò qua SSH).
#   scripts/cluster.sh render
#   scripts/cluster.sh push   <node|all>        chép code + .env + deploy/<node>/.env.cluster
#   scripts/cluster.sh up     <node|all> [vai-trò...]   all: kafka+elasticsearch cả 3 máy trước
#   scripts/cluster.sh down   <node|all> [vai-trò...]
#   scripts/cluster.sh status <node|all> [vai-trò...]
# Lần push đầu ghi host key vào deploy/known_hosts (pin); sau đó SSH bắt buộc khớp khoá đó.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
CONFIG="${CLUSTER_CONFIG:-conf/cluster.yaml}"
OUT="${CLUSTER_DEPLOY_DIR:-deploy}"
KEY="${CLUSTER_SSH_KEY:-$HOME/.ssh/taxi_cluster}"
USER_="${CLUSTER_SSH_USER:-ubuntu}"
REMOTE="${CLUSTER_REMOTE_DIR:-nyc-taxi-analytics}"
KNOWN="$OUT/known_hosts"
PY="${PYTHON:-venv/bin/python}"
[[ -x "$PY" ]] || PY=python3
SYNC=(Makefile pyproject.toml requirements.txt airflow conf docker kibana scripts src
  dataset/reference dataset/sim_store .spark)

log() { printf '%s [cluster] %s\n' "$(date '+%H:%M:%S')" "$*"; }
die() { log "ERROR: $*"; exit 1; }
usage() { sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
plan() { PYTHONPATH=src "$PY" -m serving.cluster_plan "$@" "$CONFIG"; }

# NODES[i] = "hostname address vai-trò,..."
NODES_TEXT="$(plan nodes)" || die "$CONFIG is invalid"
mapfile -t NODES <<<"$NODES_TEXT"
pick() {
  local line
  for line in "${NODES[@]}"; do
    [[ "$1" == all || "${line%% *}" == "$1" ]] && echo "$line"
  done
}

rssh() {
  # rssh <address> <lệnh>
  ssh -i "$KEY" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile="$KNOWN" "$USER_@$1" "$2"
}

pin() {
  # Ghi host key lần đầu; in fingerprint để đối chiếu với `ssh-keygen -lf` trên VM
  local address="$1"
  mkdir -p "$OUT"
  if ! ssh-keygen -F "$address" -f "$KNOWN" >/dev/null 2>&1; then
    ssh-keyscan -T 10 -t ed25519 "$address" 2>/dev/null >>"$KNOWN" || die "cannot read host key of $address"
    log "pinned host key $address: $(ssh-keygen -lf <(ssh-keygen -F "$address" -f "$KNOWN" | grep -v '^#') | cut -d' ' -f2)"
  fi
}

do_push() {
  local host address roles paths=() p
  read -r host address roles <<<"$1"
  [[ -f "$OUT/$host/.env.cluster" ]] || die "$OUT/$host/.env.cluster is missing (run: $0 render)"
  [[ -f .env ]] || die ".env is missing on the host"
  pin "$address"
  for p in "${SYNC[@]}"; do [[ -e "$p" ]] && paths+=("$p"); done
  log "$host: syncing code"
  tar -czf - --exclude=__pycache__ --exclude='*.pyc' --exclude=dataset/sim_store "${paths[@]}" \
    | rssh "$address" "mkdir -p $REMOTE && tar -xzf - -C $REMOTE"
  # kho simulator trên node có thể đã được nối dài (--extend): chỉ chép file còn thiếu
  if [[ -d dataset/sim_store ]]; then
    tar -czf - --exclude=clock.json dataset/sim_store \
      | rssh "$address" "tar -xzf - --skip-old-files -C $REMOTE"
  fi
  rssh "$address" "umask 077 && cat > $REMOTE/.env" <.env
  rssh "$address" "umask 077 && cat > $REMOTE/.env.cluster" <"$OUT/$host/.env.cluster"
  log "$host: copied code, .env, .env.cluster"
}

remote_deploy() {
  # remote_deploy <dòng node> <up|down|status> [vai-trò...]: mặc định mọi vai trò của máy
  local host address roles action="$2"
  read -r host address roles <<<"$1"
  shift 2
  local want=("$@")
  ((${#want[@]})) || IFS=, read -ra want <<<"$roles"
  log "$host: deploy.sh $action ${want[*]}"
  rssh "$address" "cd $REMOTE && bash scripts/deploy.sh $action ${want[*]}" 2>&1 | sed "s/^/[$host] /"
}

# Bật cả cụm: kafka + elasticsearch song song trên 3 máy (quorum cần đa số), rồi phần còn lại
up_all() {
  local line pids=() roles base=()
  for line in "${NODES[@]}"; do
    read -r _ _ roles <<<"$line"
    base=()
    [[ ",$roles," == *,kafka,* ]] && base+=(kafka)
    [[ ",$roles," == *,elasticsearch,* ]] && base+=(elasticsearch)
    ((${#base[@]})) || continue
    remote_deploy "$line" up "${base[@]}" &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" || die "failed to start kafka/elasticsearch"; done
  for line in "${NODES[@]}"; do remote_deploy "$line" up; done
}

[[ $# -ge 1 ]] || usage
ACTION="$1"
shift
case "$ACTION" in
  render) plan render --out "$OUT"; exit ;;
  push | up | down | status) [[ $# -ge 1 ]] || usage ;;
  *) usage ;;
esac
TARGET="$1"
shift
mapfile -t LINES < <(pick "$TARGET")
((${#LINES[@]})) || die "no node $TARGET in $CONFIG"

case "$ACTION" in
  push) for line in "${LINES[@]}"; do do_push "$line"; done ;;
  up)
    if [[ "$TARGET" == all && $# -eq 0 ]]; then up_all
    elif [[ "$TARGET" == all ]]; then
      # chỉ định vai trò trên cả cụm: chạy song song để kafka/ES đủ quorum
      pids=()
      for line in "${LINES[@]}"; do remote_deploy "$line" up "$@" & pids+=($!); done
      for p in "${pids[@]}"; do wait "$p" || die "failed to start $*"; done
    else
      for line in "${LINES[@]}"; do remote_deploy "$line" up "$@"; done
    fi
    ;;
  down | status) for line in "${LINES[@]}"; do remote_deploy "$line" "$ACTION" "$@"; done ;;
esac
