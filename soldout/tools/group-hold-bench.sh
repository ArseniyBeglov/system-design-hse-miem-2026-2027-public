#!/usr/bin/env bash
# Замеры HW1. Сбрасывает только данные изолированного проекта hw1-v3-codex.
set -euo pipefail
step=${1:?укажите baseline, opt-1 или opt-2}
case "$step" in baseline|opt-1|opt-2) ;; *) exit 2;; esac
label=${2:-$step}
case "$label" in baseline|opt-1|opt-2|opt-1-repeat|opt-2-repeat|candidate) ;; *) exit 2;; esac
export COMPOSE_PROJECT_NAME=hw1-v3-codex SEED_SEATS_PER_EVENT=4000 OTEL_NOISY_SAMPLER_ARG=1
ov="-f compose/lesson-02.yml -f compose/lesson-04.yml -f compose/lite.yml"
dc=(docker compose -f docker-compose.yml -f compose/lesson-02.yml -f compose/lesson-04.yml -f compose/lite.yml)
makeopts=("COMPOSE_OVERLAYS=$ov" PROFILES= K6_OUT= "STEP=$label")
dir="../hw/hw1/artifacts/group-hold/$label"
mkdir -p "$dir" k6/results
id=$("${dc[@]}" ps -q postgres)
test -n "$id"
test "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$id")" = "$COMPOSE_PROJECT_NAME"
reset_data() {
  "${dc[@]}" stop soldout >/dev/null
  "${dc[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -U soldout -d soldout -c \
    "TRUNCATE order_items, tickets, payments, orders, holds, hold_groups, notifications, outbox, catalog_seat_state, catalog_sector_version, admissions CASCADE;" >/dev/null
  "${dc[@]}" exec -T valkey valkey-cli FLUSHDB >/dev/null
  "${dc[@]}" start soldout >/dev/null
  for i in {1..60}; do curl -fsS http://localhost:8080/readyz >/dev/null 2>&1 && break; sleep 1; done
  curl -fsS http://localhost:8080/readyz >/dev/null
  sleep 2
}
reset_data
run="docker compose -f docker-compose.yml $ov --profile load run --rm --no-deps"
set +e
make storm "${makeopts[@]}" "K6_RUN=$run -e STORM_VUS=30 -e STORM_DURATION=15s k6 run" > "$dir/control.log" 2>&1
control_rc=$?
set -e
cp "k6/results/storm-$label.json" "$dir/control.json"
reset_data
make pg-reset "${makeopts[@]}" > "$dir/pg-reset.txt" 2>&1
{
 echo "step=$step"
 echo "sha=$(git rev-parse HEAD)"
 echo "date=$(date -u +%FT%TZ)"
 echo "mode=lite; seed=4000/event; overlays=$ov"
 echo "scenario=12 iterations/s, 90s; control=30 VU, 15s + ramps"
 echo "scenario_blob=$(git hash-object k6/group-hold.js)"
 docker version --format 'docker={{.Server.Version}}'
 docker compose version
 go version
 docker info --format 'cpus={{.NCPU}} memory_bytes={{.MemTotal}}'
 "${dc[@]}" config --services
} > "$dir/environment.txt"
start=$(date +%s)
set +e
"${dc[@]}" --profile load run --rm --no-deps k6 run --summary-export="/results/group-$label.json" /scripts/group-hold.js > "$dir/k6.log" 2>&1 &
load_pid=$!
sleep 10
make pprof-top "${makeopts[@]}" > "$dir/pprof-command.log" 2>&1
cp "k6/results/pprof-top-$label.txt" "$dir/pprof-top.txt"
make pg-activity "${makeopts[@]}" > "$dir/pg-activity.txt" 2>&1
docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' |
 grep "^$COMPOSE_PROJECT_NAME-" > "$dir/docker-stats.txt"
wait "$load_pid"
load_rc=$?
set -e
end=$(date +%s)
if ! test -s "k6/results/group-$label.json"; then
 echo "k6 завершился без сводки, код $load_rc. См. $dir/k6.log" >&2
 exit 1
fi
cp "k6/results/group-$label.json" "$dir/k6-summary.json"
make pg-top "${makeopts[@]}" > "$dir/pg-top.txt"
make explain-seatstates "${makeopts[@]}" > "$dir/explain-seatstates.txt"
"${dc[@]}" exec -T postgres psql -U soldout -d soldout -c \
 "EXPLAIN (ANALYZE, BUFFERS) SELECT seat_id FROM holds WHERE event_id='10000000-0000-4000-8000-000000000001' AND seat_id=ANY(ARRAY(SELECT generate_series(1,1000)::bigint)) AND status IN ('active','confirmed');" > "$dir/explain-group-taken.txt"

for i in {1..60}; do
 depth=$(curl -fsS http://localhost:8080/metrics | awk '/^eventbus_queue_depth({| )/ {s+=$NF} END {print s+0}')
 test "$depth" = 0 && break
 sleep 1
done
curl -fsS http://localhost:8080/metrics | grep -E '^eventbus_(queue_depth|dropped_total)' > "$dir/eventbus.txt" || true
# I5 зависит от асинхронного notifier. Ждём фактического завершения доставки.
for i in {1..120}; do
 pending=$("${dc[@]}" exec -T postgres psql -At -U soldout -d soldout -c \
  "SELECT count(*) FROM orders o WHERE o.status='paid' AND NOT EXISTS (SELECT 1 FROM notifications n WHERE n.kind='tickets_issued' AND n.payload->>'order_id'=o.id::text)")
 test "$pending" = 0 && break
 sleep 1
done
echo "pending_notifications=$pending" > "$dir/notifier-drain.txt"
make invariants "${makeopts[@]}" > "$dir/invariants.txt" 2>&1
q='{ name = "POST /v1/holds/group" }'
curl -fsSG http://localhost:3200/api/search --data-urlencode "q=$q" --data-urlencode "start=$start" --data-urlencode "end=$((end+10))" --data-urlencode 'limit=1000' > "$dir/trace-search.json"
trace=$(python3 - "$dir/trace-search.json" <<'PY'
import json,sys
tr=json.load(open(sys.argv[1])).get("traces",[])
print(max(tr,key=lambda t:t.get("durationMs",0))["traceID"] if tr else "")
PY
)
if test -n "$trace"; then
 make trace-json "${makeopts[@]}" "TRACE=$trace" > "$dir/trace-command.txt"
 cp "k6/results/trace-$trace.json" "$dir/trace.json"
fi
printf 'start_epoch=%s\nend_epoch=%s\ncontrol_rc=%s\nload_rc=%s\ntrace_id=%s\n' "$start" "$end" "$control_rc" "$load_rc" "$trace" >> "$dir/environment.txt"
echo "$step control=$control_rc load=$load_rc trace=$trace"
exit "$load_rc"
