#!/usr/bin/env bash
# Dựng hạ tầng cho cụm trên host Linux: bridge localbr, cho phép forward, khoá SSH, VM Multipass.
# Chạy lại an toàn: phần nào đã có thì bỏ qua. Máy, IP lấy từ conf/cluster.yaml.
#   infra/vm/mkvm.sh               # cần sudo cho bridge + systemd unit
# Spec VM: VM_SPEC_<node>="<vCPU> <RAM> <disk>", mặc định node1 4 7G 40G, còn lại 4 6G 35G.
set -euo pipefail
cd "$(dirname "$0")/../.."

BRIDGE=localbr
HOST_CIDR="${HOST_CIDR:-10.13.31.1/24}"
KEY="${CLUSTER_SSH_KEY:-$HOME/.ssh/taxi_cluster}"
OUT=deploy/vm
PY="${PYTHON:-venv/bin/python}"
[[ -x "$PY" ]] || PY=python3

log() { printf '%s [vm] %s\n' "$(date '+%H:%M:%S')" "$*"; }

for cmd in multipass nmcli docker; do
  command -v "$cmd" >/dev/null || { log "LỖI: thiếu $cmd"; exit 1; }
done

# bridge chỉ nối host với VM (không gắn card mạng thật), host giữ địa chỉ .1
if ! ip link show "$BRIDGE" >/dev/null 2>&1; then
  log "tạo bridge $BRIDGE $HOST_CIDR"
  sudo nmcli connection add type bridge ifname "$BRIDGE" con-name "$BRIDGE" \
    ipv4.method manual ipv4.addresses "$HOST_CIDR" ipv6.method disabled
  sudo nmcli connection up "$BRIDGE"
fi

# Docker đặt FORWARD policy DROP: mở riêng cho bridge để VM gọi nhau và gọi Silo trên host
if ! systemctl is-enabled --quiet localbr-forward.service 2>/dev/null; then
  log "cài localbr-forward.service"
  sudo install -m 644 infra/vm/localbr-forward.service /etc/systemd/system/
  sudo systemctl daemon-reload
  sudo systemctl enable --now localbr-forward.service
fi

if [[ ! -f "$KEY" ]]; then
  log "tạo khoá SSH $KEY"
  ssh-keygen -q -t ed25519 -N "" -C taxi-cluster -f "$KEY"
fi

mkdir -p "$OUT"
while read -r host address _; do
  spec_var="VM_SPEC_$host"
  default="4 6G 35G"
  [[ "$host" == node1 ]] && default="4 7G 40G"
  read -r cpus mem disk <<<"${!spec_var:-$default}"
  # lệnh trong vòng lặp không được đọc stdin (danh sách máy)
  if multipass info "$host" </dev/null >/dev/null 2>&1; then
    log "$host đã có"
    continue
  fi
  # MAC cố định theo octet cuối để netplan trong VM khớp đúng card bridge
  octet="${address##*.}"
  mac=$(printf '52:54:00:13:31:%02x' "$octet")
  sed -e "s|@HOST@|$host|" -e "s|@MAC@|$mac|" -e "s|@ADDRESS@|$address|" \
    -e "s|@KEY@|$(cat "$KEY.pub")|" infra/vm/cloud-init.yaml >"$OUT/$host.yaml"
  log "tạo $host ($address, $cpus vCPU, $mem RAM, $disk disk)"
  multipass launch 24.04 --name "$host" --cpus "$cpus" --memory "$mem" --disk "$disk" \
    --timeout 1200 --network "name=$BRIDGE,mode=manual,mac=$mac" --cloud-init "$OUT/$host.yaml" </dev/null
done < <(PYTHONPATH=src "$PY" -m serving.cluster_plan nodes conf/cluster.yaml)

# pin host key qua multipass exec (kênh tin cậy) cho cluster.sh, rồi kiểm SSH + Docker
KNOWN=deploy/known_hosts
while read -r host address _; do
  if ! ssh-keygen -F "$address" -f "$KNOWN" >/dev/null 2>&1; then
    hostkey=$(multipass exec "$host" -- cat /etc/ssh/ssh_host_ed25519_key.pub </dev/null | cut -d' ' -f1,2)
    echo "$address $hostkey" >>"$KNOWN"
    log "$host: đã pin host key"
  fi
  ssh -n -i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile="$KNOWN" \
    -o ConnectTimeout=10 "ubuntu@$address" 'docker info --format "{{.ServerVersion}}" >/dev/null' \
    && log "$host $address: SSH + Docker OK"
done < <(PYTHONPATH=src "$PY" -m serving.cluster_plan nodes conf/cluster.yaml)
