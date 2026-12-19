#!/usr/bin/env bash
# Lệnh cho buổi demo (docs/DEMO.md). Chạy trên host trong thư mục repo.
#   scripts/demo.sh prep|check|links|raw|lambda|dispatch|fault-es|fault-kafka|stop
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

case "${1:-}" in
  prep)
    # T-4h trở lại: bật nguồn, chờ 1 lần batch thành công rồi pause DAG để batch không chạy giữa demo
    bash scripts/cluster.sh up node3 simulator crawler
    airflow dags unpause lambda_recompute
    start=$(date -u +%FT%TZ)
    say "chờ 1 run lambda_recompute thành công (khoảng 1 giờ)"
    until curl -fsS "$ES/batch-runs/_search?size=1&sort=started_at:desc" | py "
import json,sys
h=json.load(sys.stdin)[\"hits\"][\"hits\"]; s=h[0][\"_source\"] if h else {}
sys.exit(0 if s.get(\"status\")==\"success\" and s.get(\"started_at\",\"\")>\"$start\" else 1)"; do sleep 60; done
    airflow dags pause lambda_recompute
    say "xong: batch mới đã phục vụ, DAG đã pause"; curl -s "$API/lambda/state"; echo ;;
  check)
    bash scripts/cluster.sh status all | grep -v "\"running\"" || true
    say "ES"; curl -s "$ES/_cat/health?v"
    say "Kafka ISR raw.curb.api"; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2
    say "Đồng hồ ảo"; curl -s "$SIM/clock"; echo
    say "Lambda"; curl -s "$API/lambda/state"; echo
    say "RAM"; for n in 11 12 13; do echo "node${n: -1}: $(node $n free -m | awk "/Mem/{print \$3\"/\"\$2\" MB\"}")"; done ;;
  links)
    # dữ liệu là năm 2023 theo giờ ảo: đặt sẵn khung giờ, refresh 10 s
    to=$(vnow); from=$(py "from datetime import datetime,timedelta; print((datetime.fromisoformat(\"$to\")-timedelta(hours=12)).isoformat())")
    g="_g=(refreshInterval:(pause:!f,value:10000),time:(from:'$from',to:now))"
    for k in 2 3 4 5; do echo "K$k: $KIBANA/app/dashboards#/view/nyc-taxi-k$k?$g"; done
    for k in 0 1 6 7; do echo "K$k: $KIBANA/app/dashboards#/view/nyc-taxi-k$k"; done ;;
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
    say "/demand zone 132 (JFK) quanh cutoff $cut"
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
for d in rows[:10]: print(str(d.get(\"rank\")).rjust(2),d.get(\"zone_name\",\"\").ljust(28),\"dự báo\",round(d.get(\"predicted\",0),1),\"xe gần\",d.get(\"supply_30m\"),\"thiếu\",round(d.get(\"expected_gap\",0),1))
print(\"phát lúc:\",rows[0].get(\"forecast_made_at\") if rows else None)" ;;
  fault-es)
    say "tắt ES node3"; bash scripts/cluster.sh down node3 elasticsearch | tail -1
    sleep 5; curl -s "$ES/_cat/health?v"; curl -s -o /dev/null -w "API /lambda/state: %{http_code}\n" "$API/lambda/state"
    read -rp "Enter để bật lại ES node3..."
    t0=$(date +%s); bash scripts/cluster.sh up node3 elasticsearch | tail -1
    until curl -s "$ES/_cat/health" | grep -q green; do sleep 2; done
    echo "green sau $(( $(date +%s) - t0 )) s kể từ lệnh bật" ;;
  fault-kafka)
    say "tắt Kafka node2"; bash scripts/cluster.sh down node2 kafka | tail -1
    sleep 5; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2
    read -rp "Enter để bật lại Kafka node2..."
    t0=$(date +%s); bash scripts/cluster.sh up node2 kafka | tail -1
    until kafka kafka-topics.sh --describe --under-replicated-partitions | grep -q . ; [ $? -ne 0 ]; do sleep 2; done
    echo "ISR đủ 3 sau $(( $(date +%s) - t0 )) s"; kafka kafka-topics.sh --describe --topic raw.curb.api | tail -n +2 ;;
  stop)
    # đồng hồ ảo dừng khi tắt simulator
    bash scripts/cluster.sh down node3 simulator crawler
    airflow dags pause lambda_recompute; curl -s "$SIM/clock" || echo "simulator đã tắt" ;;
  *) echo "Dùng: $0 prep|check|links|raw|lambda|dispatch|fault-es|fault-kafka|stop" >&2; exit 2 ;;
esac
