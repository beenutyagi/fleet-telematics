#!/usr/bin/env bash
# Measures how many events per second this computer can process, and how long an event takes from its
# event time until it is written to PostgreSQL. Runs in a separate, temporary copy of the system.
#
# Usage: scripts/load-test.sh [events per second ...]
# Each simulated vehicle sends one event per second, so 1000 events per second means 1000 vehicles.
set -euo pipefail
cd "$(dirname "$0")/.."

rates=("$@")
[[ ${#rates[@]} -gt 0 ]] || rates=(500 1000 2000 4000)
measure=30 # seconds measured per rate
warm_up=10 # seconds ignored at the start of each rate
report=docs/load-test-results.md

[[ -e .env ]] || { echo "Run scripts/init-env.sh first."; exit 1; }
if [[ -n "$(docker compose ps -q 2>/dev/null)" ]]; then
  echo "Run 'docker compose stop' first, so the normal system does not use up the computer's power."
  exit 1
fi

dc() { docker compose -p fleet-loadtest -f compose.yaml -f scripts/compose.load.yaml "$@"; }
sql() { dc exec -T postgres sh -c 'psql -qAt -F " " -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"' sh "$1"; }

work=$(mktemp -d)
cleanup() {
  dc down -v >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

run_vehicles() { SIMULATOR_VEHICLES=$1 dc up -d --no-deps --wait --force-recreate simulator >/dev/null 2>&1; }

# Waits until no new events have been stored for 3 seconds.
drain() {
  local last=-1 now
  for _ in $(seq 1 40); do
    now=$(sql "select count(*) from telemetry")
    [[ "$now" == "$last" ]] && return
    last=$now
    sleep 3
  done
}

echo "Starting a temporary copy of the system"
dc up -d --build --wait ingestion-api processor >"$work/up.log" 2>&1 || { tail -20 "$work/up.log"; exit 1; }
echo "Warming up"
run_vehicles 500
sleep 20
dc stop simulator >/dev/null 2>&1
drain

for rate in "${rates[@]}"; do
  sql "truncate telemetry"
  run_vehicles "$rate"
  sleep $((warm_up + measure / 2))
  cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' | tr -d '%' | awk '{ sum += $1 } END { printf "%.0f", sum }')
  sleep $((measure / 2 + 3))
  dc stop simulator >/dev/null 2>&1
  drain
  # Delay is measured from the time an event was due, so a sender that falls behind makes it worse, not
  # better. The last tick is left out, because stopping the vehicles may cut it short.
  read -r stored_rate p50 p95 p99 worst missing < <(sql "
    with bounds as (
      select min(event_time) + interval '$warm_up seconds' as first,
             min(event_time) + interval '$((warm_up + measure)) seconds' as last,
             max(event_time) as final
      from telemetry),
    delays as (
      select extract(epoch from stored_at - event_time) * 1000 as ms
      from telemetry, bounds where event_time >= first and event_time < last),
    ticks as (
      select count(*) as events, count(distinct event_time) as ticks, min(event_time) as earliest
      from telemetry, bounds where event_time < final)
    select (select round(count(*) / $measure.0) from telemetry, bounds where stored_at >= first and stored_at < last),
           round(percentile_cont(0.5) within group (order by ms)),
           round(percentile_cont(0.95) within group (order by ms)),
           round(percentile_cont(0.99) within group (order by ms)),
           round(max(ms)),
           (select round(extract(epoch from final - earliest)) * $rate - events from ticks, bounds)
    from delays")
  echo "| $rate | $stored_rate | $p50 | $p95 | $p99 | $worst | $missing | $cpu% |" | tee -a "$work/rows"
done

virtual=$(systemd-detect-virt 2>/dev/null || true)
{
  echo "# Load test results"
  echo
  echo "Written by \`scripts/load-test.sh\` on $(date -u +%Y-%m-%d). Do not edit by hand."
  echo
  echo "| Sent per second | Stored per second | Median delay (ms) | 95% within (ms) | 99% within (ms) | Longest (ms) | Lost | CPU |"
  echo "|---|---|---|---|---|---|---|---|"
  cat "$work/rows"
  echo
  echo "- **Delay:** from the event's own time until its row is written to PostgreSQL"
  echo "- **Duration:** $measure seconds measured per rate, after $warm_up seconds of warm-up"
  echo "- **CPU:** one sample for all containers together, where 100% is one CPU thread"
  echo "- **Load:** vehicles sending one event per second each, in batches of up to 500, without simulated faults"
  echo "- **Everything ran on one computer,** including the vehicles, so they compete for the same CPU"
  echo
  echo "## Hardware"
  echo
  echo "- **CPU:** $(lscpu | sed -n 's/^Model name: *//p'), $(nproc) threads"
  echo "- **Memory:** $(free -h | awk '/^Mem:/ { print $2 }') available to Linux"
  echo "- **System:** $(. /etc/os-release && echo "$PRETTY_NAME"), kernel $(uname -r)$([[ -n "$virtual" && "$virtual" != none ]] && echo ", virtualised ($virtual)")"
  echo "- **Docker:** $(docker version --format '{{.Server.Version}}')"
} >"$report"
echo "Saved to $report"
