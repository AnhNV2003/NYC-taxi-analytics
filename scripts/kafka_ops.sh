#!/usr/bin/env bash
# Thao tác quorum/partition Kafka, chạy TRONG container kafka (deploy.sh pipe qua `exec -T bash -s`).
#   join                      : vào quorum làm voter nếu số voter < min(3, số broker)
#   rebalance [id-loại-trừ]   : tạo topic thiếu, đưa RF về min(RF_TARGET, broker), chia đều partition
#   leave <id> <controllers>  : rút voter `id` (controllers = id@host:port,...), bù observer nếu thiếu
set -euo pipefail

export KAFKA_HEAP_OPTS="-Xmx128m"
B=/opt/kafka/bin
S=localhost:9092
RF_TARGET="${RF_TARGET:-3}"
MIN_ISR="${MIN_ISR:-2}"
TOPICS="${TOPICS:-}"
PARTITIONS="${PARTITIONS:-3}"
TIMEOUT="${TIMEOUT:-1800}"
cd /tmp

log() { printf '[kafka] %s\n' "$*"; }
die() { log "LỖI: $*"; exit 1; }

quorum() { "$B/kafka-metadata-quorum.sh" --bootstrap-server "$S" "$@" 2>/dev/null; }

# id các voter, mỗi dòng một id
voters() { quorum describe --status | sed -n 's/^CurrentVoters:[[:space:]]*//p' | grep -o '"id": *[0-9]*' | grep -o '[0-9]*$'; }

# broker đang sống (không fenced), cách nhau dấu phẩy
live_brokers() {
  "$B/kafka-broker-api-versions.sh" --bootstrap-server "$S" 2>/dev/null \
    | sed -n 's/.*(id: \([0-9]*\) rack.*/\1/p' | sort -n | paste -sd, -
}

wait_for() {
  # wait_for <mô tả> <lệnh...>
  local what="$1" deadline=$((SECONDS + TIMEOUT))
  shift
  until "$@"; do
    ((SECONDS < deadline)) || return 1
    log "chờ $what"
    sleep 3
  done
}

# bắt output trước rồi mới so khớp: `| grep -q` với pipefail dễ dính SIGPIPE, cho kết quả sai
is_voter() { [[ ",$(voters | paste -sd, -)," == *",$1,"* ]]; }

# lag của node `id` trong describe --replication (cột 4)
lag_of() { quorum describe --replication | awk -v id="$1" '$1 == id {print $4; exit}'; }
caught_up() { [[ "$(lag_of "$1")" == 0 ]]; }

do_join() {
  local self n_voters brokers want
  self="$(sed -n 's/^node.id=//p' /opt/kafka/config/server.properties)"
  if is_voter "$self"; then
    log "node $self đã là controller voter"
    return
  fi
  brokers="$(live_brokers | tr ',' '\n' | grep -c . || true)"
  n_voters="$(voters | grep -c . || true)"
  want=$((brokers < 3 ? brokers : 3))
  if ((n_voters >= want)); then
    log "quorum đủ $n_voters voter (cần $want), node $self chạy observer"
    return
  fi
  wait_for "node $self bắt kịp metadata" caught_up "$self" || die "observer $self không bắt kịp"
  log "thêm node $self vào quorum ($n_voters -> $((n_voters + 1)) voter)"
  quorum --command-config /opt/kafka/config/server.properties add-controller \
    || die "add-controller thất bại"
  wait_for "node $self thành voter" is_voter "$self" || die "node $self chưa thành voter"
  log "quorum: voter $(voters | paste -sd, -)"
}

# Kế hoạch reassignment (JSON) từ describe: giữ replica còn sống, bù/cắt về rf, cân tải
plan_json() {
  awk -v live="$1" -v rf="$2" '
    function has(s, b) { return index("," s ",", "," b ",") > 0 }
    function repl(s, a, b,   n, x, i, out) {
      n = split(s, x, ","); out = ""
      for (i = 1; i <= n; i++) out = out (i > 1 ? "," : "") (x[i] == a ? b : x[i])
      return out
    }
    function lightest(s,   b, best) {
      best = ""
      for (b in load) if (!has(s, b) && (best == "" || load[b] < load[best] || (load[b] == load[best] && b + 0 < best + 0))) best = b
      return best
    }
    BEGIN { n = split(live, L, ","); for (i = 1; i <= n; i++) load[L[i]] = 0 }
    /Partition:/ {
      t = p = r = ""
      for (i = 1; i <= NF; i++) {
        if ($i == "Topic:") t = $(i + 1)
        if ($i == "Partition:") p = $(i + 1)
        if ($i == "Replicas:") r = $(i + 1)
      }
      k = ++np; T[k] = t; P[k] = p; O[k] = r
      m = split(r, R, ","); c = 0; s = ""
      for (i = 1; i <= m; i++) if ((R[i] in load) && c < rf) { s = s (c ? "," : "") R[i]; c++; load[R[i]]++ }
      N[k] = s; C[k] = c
    }
    END {
      for (k = 1; k <= np; k++) while (C[k] < rf) {
        b = lightest(N[k]); if (b == "") break
        N[k] = N[k] (C[k] ? "," : "") b; C[k]++; load[b]++
      }
      for (it = 0; it < 100000; it++) {
        hi = lo = ""
        for (b in load) {
          if (hi == "" || load[b] > load[hi] || (load[b] == load[hi] && b + 0 < hi + 0)) hi = b
          if (lo == "" || load[b] < load[lo] || (load[b] == load[lo] && b + 0 < lo + 0)) lo = b
        }
        if (hi == "" || load[hi] - load[lo] <= 1) break
        moved = 0
        for (k = 1; k <= np && !moved; k++) if (has(N[k], hi) && !has(N[k], lo)) {
          N[k] = repl(N[k], hi, lo); load[hi]--; load[lo]++; moved = 1
        }
        if (!moved) break
      }
      out = ""
      for (k = 1; k <= np; k++) if (N[k] != O[k] && N[k] != "")
        out = out (out ? "," : "") "{\"topic\":\"" T[k] "\",\"partition\":" P[k] ",\"replicas\":[" N[k] "]}"
      if (out) print "{\"version\":1,\"partitions\":[" out "]}"
    }'
}

reassign_idle() {
  local out
  out="$("$B/kafka-reassign-partitions.sh" --bootstrap-server "$S" --list 2>/dev/null)"
  [[ "$out" == *"No partition reassignments"* ]]
}
reassign_done() {
  local out
  out="$("$B/kafka-reassign-partitions.sh" --bootstrap-server "$S" \
    --reassignment-json-file /tmp/taxi-plan.json --verify 2>/dev/null)" || return 1
  [[ "$out" != *"in progress"* ]]
}

set_min_isr() {
  local t
  for t in $1; do
    "$B/kafka-configs.sh" --bootstrap-server "$S" --alter --entity-type topics --entity-name "$t" \
      --add-config "min.insync.replicas=$2" >/dev/null
  done
}

do_rebalance() {
  local exclude="${1:-}" live n rf isr topics t parts
  live="$(live_brokers | tr ',' '\n' | grep -vx "${exclude:-x}" | paste -sd, -)"
  [[ -n "$live" ]] || die "không còn broker nào nhận partition"
  n="$(tr ',' '\n' <<<"$live" | grep -c .)"
  rf=$((n < RF_TARGET ? n : RF_TARGET))
  isr=$((rf - 1 < MIN_ISR ? rf - 1 : MIN_ISR))
  ((isr >= 1)) || isr=1
  for t in $TOPICS; do
    "$B/kafka-topics.sh" --bootstrap-server "$S" --create --if-not-exists --topic "$t" \
      --partitions "$PARTITIONS" --replication-factor "$rf" --config "min.insync.replicas=$isr" \
      >/dev/null 2>&1 && true
  done
  topics="$("$B/kafka-topics.sh" --bootstrap-server "$S" --list 2>/dev/null | grep -v '^__cluster_metadata$' | paste -sd' ' -)"
  [[ -n "$topics" ]] || { log "chưa có topic nào"; return; }
  log "cân bằng partition: broker [$live], replication $rf, min ISR $isr${exclude:+, rút broker $exclude}"
  wait_for "reassignment cũ kết thúc" reassign_idle || die "reassignment cũ chưa xong"
  # hạ min ISR trước khi giảm replica để producer acks=all không bị chặn
  [[ -n "$exclude" ]] && set_min_isr "$topics" "$isr"
  parts="$(for t in $topics; do "$B/kafka-topics.sh" --bootstrap-server "$S" --describe --topic "$t" 2>/dev/null; done)"
  plan_json "$live" "$rf" <<<"$parts" >/tmp/taxi-plan.json
  if [[ -s /tmp/taxi-plan.json ]]; then
    log "chuyển $(grep -o '"partition"' /tmp/taxi-plan.json | wc -l) partition"
    "$B/kafka-reassign-partitions.sh" --bootstrap-server "$S" \
      --reassignment-json-file /tmp/taxi-plan.json --execute >/dev/null \
      || die "không chạy được reassignment"
    wait_for "chuyển partition" reassign_done || die "hết giờ chờ chuyển partition"
    log "chuyển partition xong"
  else
    log "phân bổ partition đã đúng, không cần chuyển"
  fi
  set_min_isr "$topics" "$isr"
  local under
  under="$("$B/kafka-topics.sh" --bootstrap-server "$S" --describe --under-replicated-partitions 2>/dev/null | grep -c Partition: || true)"
  log "partition thiếu replica: $under"
}

do_leave() {
  local self="$1" controllers="$2" remaining want n_voters cand endpoint dir
  if ! is_voter "$self"; then
    log "node $self không phải voter, không cần rút khỏi quorum"
    return
  fi
  remaining="$(live_brokers | tr ',' '\n' | grep -vx "$self" | grep -c . || true)"
  want=$((remaining < 3 ? remaining : 3))
  n_voters="$(voters | grep -c .)"
  if ((n_voters - 1 < want)); then
    # chọn observer đã bắt kịp để nâng lên voter trước khi rút
    for cand in $(quorum describe --replication | awk '$NF == "Observer" && $4 == 0 {print $1}'); do
      [[ "$cand" == "$self" ]] && continue
      endpoint="$(tr ',' '\n' <<<"$controllers" | sed -n "s/^$cand@//p")"
      dir="$(quorum describe --replication | awk -v id="$cand" '$1 == id {print $2; exit}')"
      [[ -n "$endpoint" && -n "$dir" ]] || continue
      log "nâng observer $cand ($endpoint) lên voter"
      rm -rf /tmp/promote && mkdir -p /tmp/promote/meta
      printf 'version=1\ncluster.id=%s\nnode.id=%s\ndirectory.id=%s\n' \
        "$CLUSTER_ID" "$cand" "$dir" >/tmp/promote/meta/meta.properties
      printf '%s\n' "process.roles=broker,controller" "node.id=$cand" \
        "controller.listener.names=CONTROLLER" "listeners=CONTROLLER://$endpoint" \
        "advertised.listeners=CONTROLLER://$endpoint" \
        "listener.security.protocol.map=CONTROLLER:PLAINTEXT" \
        "log.dirs=/tmp/promote/meta" >/tmp/promote/node.properties
      if quorum --command-config /tmp/promote/node.properties add-controller \
        && wait_for "node $cand thành voter" is_voter "$cand"; then
        break
      fi
      log "CẢNH BÁO: không nâng được $cand"
    done
  fi
  dir="$(sed -n 's/^directory.id=//p' "${KAFKA_LOG_DIRS:-/var/lib/kafka/data}/meta.properties")"
  log "rút node $self (directory $dir) khỏi quorum"
  quorum remove-controller --controller-id "$self" --controller-directory-id "$dir" \
    || die "remove-controller thất bại"
  not_voter() { ! is_voter "$self"; }
  wait_for "node $self rời quorum" not_voter || die "node $self vẫn là voter"
  log "quorum: voter $(voters | paste -sd, -)"
}

case "${1:-}" in
  join) do_join ;;
  rebalance) do_rebalance "${2:-}" ;;
  leave) do_leave "$2" "$3" ;;
  *) die "lệnh không hợp lệ: ${1:-}" ;;
esac
