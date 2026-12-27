#!/usr/bin/env bash
# Kills the stream processor while events are flowing, restarts it, and checks that nothing was lost or
# counted twice. Runs in a separate, temporary copy of the system, so your own data is not touched.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -e .env ]] || { echo "Run scripts/init-env.sh first."; exit 1; }

dc() { docker compose -p fleet-demo -f compose.yaml -f scripts/compose.demo.yaml "$@"; }
sql() { dc exec -T postgres sh -c 'psql -qAt -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"' sh "$1"; }
step() { printf '\n==> %s\n' "$*"; }

work=$(mktemp -d)
cleanup() {
  dc down -v >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

step "Starting a temporary copy of the system"
dc up -d --build --wait processor simulator >"$work/up.log" 2>&1 || { tail -20 "$work/up.log"; exit 1; }

step "Sending events for 20 seconds"
sleep 20
before=$(sql "select count(*) from telemetry")
echo "Events stored so far: $before"

step "Killing the processor without warning (SIGKILL)"
dc kill -s KILL processor >/dev/null 2>&1
sleep 5
echo "Vehicles kept sending for 5 seconds while it was down."

step "Restarting the processor"
started=$SECONDS
dc up -d --no-deps --wait processor >/dev/null 2>&1
echo "Healthy again after $((SECONDS - started)) seconds."
sleep 10

step "Stopping the vehicles and waiting for the last results"
dc stop simulator >/dev/null 2>&1

# Every accepted message, including deliberate duplicates, is still in the raw topic.
dc exec -T kafka sh -c 'KAFKA_HEAP_OPTS=-Xmx128m /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic telemetry.raw --from-beginning --timeout-ms 8000 2>/dev/null' \
  | grep -oE '"eventId":"[^"]+"' | cut -d'"' -f4 | LC_ALL=C sort >"$work/sent" || true
sent=$(wc -l <"$work/sent")
LC_ALL=C sort -u "$work/sent" >"$work/unique"
unique=$(wc -l <"$work/unique")

counted=0
for _ in $(seq 1 30); do
  counted=$(sql "select coalesce(sum(events), 0) from vehicle_stats")
  [[ "$counted" -ge "$unique" ]] && break
  sleep 2
done
sql "select event_id from telemetry" | LC_ALL=C sort >"$work/stored"
stored=$(wc -l <"$work/stored")
lost=$(LC_ALL=C comm -23 "$work/unique" "$work/stored" | wc -l)
extra=$(LC_ALL=C comm -13 "$work/unique" "$work/stored" | wc -l)

step "Result"
printf '%-46s %8d\n' \
  "Messages accepted by Kafka" "$sent" \
  "  of which duplicates" "$((sent - unique))" \
  "Unique events" "$unique" \
  "Events stored in PostgreSQL" "$stored" \
  "Events counted in the 1-minute statistics" "$counted" \
  "Lost" "$lost" \
  "Stored twice or unexpected" "$extra"

if [[ "$unique" -gt "$before" && "$before" -gt 0 && "$lost" -eq 0 && "$extra" -eq 0 \
      && "$stored" -eq "$unique" && "$counted" -eq "$unique" ]]; then
  echo "PASS: nothing was lost or counted twice."
else
  echo "FAIL: the totals do not match."
  exit 1
fi
