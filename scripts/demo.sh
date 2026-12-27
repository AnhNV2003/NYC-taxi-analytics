#!/usr/bin/env bash
# Lệnh cho buổi demo (docs/DEMO.md). Chạy trên host trong thư mục repo.
#   scripts/demo.sh up|check|links|raw|lambda|dispatch|fault-es|fault-kafka|stop
set -euo pipefail
cd "$(dirname "$0")/.."
ES=${ES:-http://10.13.31.11:9200}
API=${API:-http://10.13.31.12:8001}
SIM=${SIM:-http://10.13.31.13:8000}
KIBANA=${KIBANA:-http://127.0.0.1:5601}
KEY="$HOME/.ssh/taxi_cluster"
node() { ssh -i "$KEY" -o BatchMode=yes "ubuntu@10.13.31.$1" "${@:2}"; }
airflow() { node 11 docker exec nyc-taxi-cluster-airflow-1 airflow "$@" 2>/dev/null; }
kafka() { node 11 docker exec -e KAFKA_HEAP_OPTS=-Xmx128m nyc-taxi-cluster-kafka-1 "/opt/kafka/bin/$1" --bootstrap-server 10.13.31.11:9092 "${@:2}"; }
py() { python3 -c "$1"; }
say() { printf "\n== %s\n" "$*"; }

# giờ ảo hiện tại (New York, ISO có offset)
vnow() { curl -fsS "$SIM/clock" | py "import json,sys; print(json.load(sys.stdin)[\"virtual_now\"][:19]+\"-04:00\")"; }
# số dashboard dự án trong Kibana (K0-K8)
dashboards() { curl -fsS "http://10.13.31.11:5601/api/saved_objects/_find?type=dashboard&per_page=1" 2>/dev/null | py "import json,sys; print(json.load(sys.stdin)[\"total\"])"; }

case "${1:-}" in
  up)
    # một lệnh: bật cả cụm, giữ DAG batch pause, chờ tới khi mọi thứ cần show đã có dữ liệu mới
    t0=$(date +%s); since=$(date -u +%FT%T)
    bash scripts/cluster.sh up all
    until airflow dags pause lambda_recompute >/dev/null; do sleep 5; done
    say "Waiting until ready (max ${UP_TIMEOUT:-900} s)"
    while :; do
      miss=()
      grep -q green <<<"$(curl -fsS "$ES/_cat/health?h=status" 2>/dev/null)" || miss+=(es-green)
      [ -z "$(kafka kafka-topics.sh --describe --under-replicated-partitions 2>/dev/null)" ] || miss+=(kafka-isr)
      curl -fsS -o /dev/null "$API/lambda/state" 2>/dev/null || miss+=(api)
      curl -fsS -o /dev/null "http://10.13.31.11:5601/api/status" 2>/dev/null || miss+=(kibana)
      # thiếu dashboard thì không tự có: nạp bằng `scripts/bootstrap.sh analytics`
      [ "$(dashboards)" -ge 9 ] 2>/dev/null || miss+=(dashboards)
      grep -q '"finished":false' <<<"$(curl -fsS "$SIM/clock" 2>/dev/null)" || miss+=(clock)
      # stream và forecast đã ghi bản mới sau khi bật
      for x in "stream-metrics:@timestamp:stream" "dispatch-recommendations:processed_at:forecast"; do
        IFS=: read -r idx fld name <<<"$x"
        curl -fsS "$ES/$idx/_search?size=1&sort=$fld:desc&_source=$fld" 2>/dev/null | py "
import json,sys
h=json.load(sys.stdin)[\"hits\"][\"hits\"]
sys.exit(0 if h and h[0][\"_source\"][\"$fld\"][:19] > \"$since\" else 1)" || miss+=("$name")
      done
      ((${#miss[@]} == 0)) && break
      (( $(date +%s) - t0 > ${UP_TIMEOUT:-900} )) && { echo "TIMED OUT, still missing: ${miss[*]}"; exit 1; }
      echo "$(date +%T) waiting for: ${miss[*]}"; sleep 15
    done
    say "READY after $(( $(date +%s) - t0 )) s"
    curl -s "$SIM/clock"; echo; curl -s "$API/lambda/state" | py "
import json,sys; print(\"batch_cutoff\", json.load(sys.stdin)[0][\"batch_cutoff\"])"
    "$0" links ;;
  check)
    bash scripts/cluster.sh status all | grep -v "\"running\"" || true
    say "ES"; curl -s "$ES/_cat/health?v"
    say "Kafka ISR raw.curb.api"; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2
    say "Simulated clock"; curl -fsS "$SIM/clock" 2>/dev/null || echo "simulator is stopped"; echo
    say "Lambda"; curl -fsS "$API/lambda/state" 2>/dev/null || echo "API is stopped"; echo
    say "Kibana: $(dashboards) dashboard"
    say "RAM"; for n in 11 12 13; do echo "node${n: -1}: $(node $n free -m | awk "/Mem/{print \$3\"/\"\$2\" MB\"}")"; done ;;
  links)
    # dữ liệu là năm 2023 theo giờ ảo: đặt sẵn khung giờ, refresh 10 s
    to=$(vnow); from=$(py "from datetime import datetime,timedelta; print((datetime.fromisoformat(\"$to\")-timedelta(hours=12)).isoformat())")
    g="_g=(refreshInterval:(pause:!f,value:10000),time:(from:'$from',to:now))"
    for k in 2 3 4 5; do echo "K$k: $KIBANA/app/dashboards#/view/nyc-taxi-k$k?$g"; done
    for k in 0 1 6 7; do echo "K$k: $KIBANA/app/dashboards#/view/nyc-taxi-k$k"; done
    echo "Log: $KIBANA/app/discover#/view/nyc-taxi-logs?_g=(time:(from:now-1h,to:now))" ;;
  raw)
    # Variety: bản ghi thô đang chảy vào Kafka
    for t in raw.curb.api raw.mh.push raw.cmt.files; do
      say "$t"
      kafka kafka-console-consumer.sh --topic "$t" --from-beginning --max-messages 1 --timeout-ms 20000 2>/dev/null \
        | py "
import json,sys
e=json.loads(sys.stdin.read()); p=e[\"payload\"]
print(\"source:\",e[\"source\"],\"| content_type:\",e[\"content_type\"],\"| encoding:\",e[\"payload_encoding\"])
print(p[:700]+(\" ...\" if len(p)>700 else \"\"))"
    done ;;
  lambda)
    say "lambda-state"; curl -s "$API/lambda/state"; echo
    cut=$(curl -s "$API/lambda/state" | py "import json,sys; print(json.load(sys.stdin)[0][\"batch_cutoff\"])")
    lo=$(py "from datetime import datetime,timedelta as d; print((datetime.fromisoformat(\"$cut\")-d(hours=3)).isoformat())")
    hi=$(py "from datetime import datetime,timedelta as d; print((datetime.fromisoformat(\"$cut\")+d(hours=3)).isoformat())")
    say "/demand zone 132 (JFK) around cutoff $cut"
    curl -s -G "$API/demand" --data-urlencode "from=$lo" --data-urlencode "to=$hi" --data-urlencode zone=132 | py "
import json,sys
r=json.load(sys.stdin)
for s in r[\"served_from\"]: print(\"layer\",s[\"layer\"],s[\"from\"],\"->\",s[\"to\"],\"rows\",s[\"rows\"])
for x in sorted(r[\"rows\"],key=lambda x:x[\"window_start\"]): print(x[\"window_start\"],x[\"served_from\"].ljust(8),\"pickups\",x[\"pickups\"])" ;;
  dispatch)
    curl -s "$API/dispatch/top" | py "
import json,sys
r=json.load(sys.stdin); rows=r.get(\"rows\") or r.get(\"recommendations\") or r
rows=rows if isinstance(rows,list) else [rows]
for d in rows[:10]: print(str(d.get(\"rank\")).rjust(2),d.get(\"zone_name\",\"\").ljust(28),\"forecast\",round(d.get(\"predicted\",0),1),\"taxis nearby\",d.get(\"supply_30m\"),\"short\",round(d.get(\"expected_gap\",0),1))
print(\"issued at:\",rows[0].get(\"forecast_made_at\") if rows else None)" ;;
  fault-es)
    say "Stopping Elasticsearch on node3"; bash scripts/cluster.sh down node3 elasticsearch | tail -1
    sleep 5; curl -s "$ES/_cat/health?v"; curl -s -o /dev/null -w "API /lambda/state: %{http_code}\n" "$API/lambda/state"
    read -rp "Press Enter to restart Elasticsearch on node3..."
    t0=$(date +%s); bash scripts/cluster.sh up node3 elasticsearch | tail -1
    until grep -q green <<<"$(curl -s "$ES/_cat/health")"; do sleep 2; done
    echo "Green again after $(( $(date +%s) - t0 )) s" ;;
  fault-kafka)
    say "Stopping Kafka on node2"; bash scripts/cluster.sh down node2 kafka | tail -1
    sleep 5; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2
    read -rp "Press Enter to restart Kafka on node2..."
    t0=$(date +%s); bash scripts/cluster.sh up node2 kafka | tail -1
    # lệnh chạy được và không còn partition thiếu replica
    until out=$(kafka kafka-topics.sh --describe --under-replicated-partitions) && [ -z "$out" ]; do sleep 2; done
    echo "All 3 replicas in sync after $(( $(date +%s) - t0 )) s"; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2 ;;
  stop)
    # đồng hồ ảo dừng khi tắt simulator
    bash scripts/cluster.sh down node3 simulator crawler
    airflow dags pause lambda_recompute; curl -s "$SIM/clock" || echo "simulator stopped" ;;
  *) echo "Usage: $0 up|check|links|raw|lambda|dispatch|fault-es|fault-kafka|stop" >&2; exit 2 ;;
esac
