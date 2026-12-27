# Fleet Telematics

A real-time pipeline for vehicle data. Simulated vehicles send speed, location, fuel and engine readings once a second. The system checks them, processes them as a stream, raises alerts and shows the fleet on a live map.

Everything runs on one computer with free tools. The vehicles and their data are invented.

![Dashboard with the fleet list, live map, alerts and charts for one vehicle](docs/images/dashboard.png)

## The problem

Vehicle data arrives messy. Radios drop out, senders retry, and readings turn up twice, late or out of order. A system that ignores this shows wrong totals, repeats alerts and loses data when a part of it restarts.

This project handles those cases and includes scripts that check it does.

## Architecture

```mermaid
flowchart LR
  SIM[Simulator<br/>50 vehicles] -->|HTTP + API key| ING[Ingestion API]
  ING -->|valid| RAW[(telemetry.raw)]
  ING -->|invalid| DLT[(telemetry.dlt)]
  RAW --> PROC[Stream processor<br/>Kafka Streams]
  PROC -->|unreadable| DLT
  PROC --> OUT[(telemetry.clean<br/>vehicle.stats<br/>trips<br/>alerts)]
  OUT --> WR[Database writer<br/>inside the processor app]
  WR --> PG[(PostgreSQL)]
  PG --> API[Query API]
  OUT -->|live updates| API
  API -->|REST + Server-Sent Events| UI[React dashboard]
```

| Part | What it does |
|---|---|
| [simulator](simulator) | Moves vehicles around Bengaluru and injects duplicate, late, out-of-order and invalid events. The same seed and start time give the same messages |
| [ingestion-api](ingestion-api) | Validates events and publishes them to Kafka, keyed by vehicle. Invalid events go to a dead-letter topic with the reason |
| [processor](processor) | Removes duplicates, builds 1-minute statistics and trips, raises alerts and writes to PostgreSQL |
| [query-api](query-api) | Serves vehicle state, history, trips and alerts, and streams live updates |
| [dashboard](dashboard) | Fleet list, map, alerts, and charts for one vehicle |

Built with Java 21, Spring Boot 4.2, Apache Kafka 4.4 and Kafka Streams, PostgreSQL 18, React 19 and TypeScript.

## Run it

You need Docker with Compose, about 4 GB of free memory, and an internet connection for the first build and the map.

```bash
scripts/init-env.sh     # once: creates .env with random secrets
docker compose up
```

Then open http://localhost:8080. The first start downloads images and builds the services, so it takes several minutes. Alerts begin to appear within the first few minutes.

`docker compose down` stops the system and keeps the data. `docker compose down -v` also deletes the data.

| Address | Service |
|---|---|
| http://localhost:8080 | Dashboard, and the query API under `/api/v1` |
| http://localhost:8081 | Ingestion API |
| http://localhost:8081/actuator/health | Health. Also on ports 8082 (query API), 8083 (processor) and 8084 (simulator) |
| http://localhost:8083/actuator/metrics | Metrics, on the same four ports |

All ports are open to your own computer only. The services write structured JSON logs, which `docker compose logs` shows.

### Settings

| Setting | Where |
|---|---|
| Number of vehicles and random seed | `SIMULATOR_VEHICLES` and `SIMULATOR_SEED` in `.env` |
| Alert limits, late limit, trip gap, history length | [processor/application.yml](processor/src/main/resources/application.yml) |
| Fault rates and how often vehicles misbehave | [simulator/application.yml](simulator/src/main/resources/application.yml) |
| Limits drawn on the map and charts | [dashboard/src/config.ts](dashboard/src/config.ts), which must match the processor |

## API

| Request | Returns |
|---|---|
| `POST :8081/api/v1/events` | Accepts a JSON array of up to 500 events. Needs the `X-API-Key` header |
| `GET /api/v1/vehicles` and `/vehicles/{id}` | Latest state |
| `GET /api/v1/vehicles/{id}/telemetry` | Readings, with `from` and `to` |
| `GET /api/v1/vehicles/{id}/stats` | 1-minute statistics, with `from` and `to` |
| `GET /api/v1/vehicles/{id}/trips` | Trips, with `from` and `to` |
| `GET /api/v1/alerts` | Alerts, with `vehicleId`, `type` and `status` |
| `GET /api/v1/stream` | Live updates as Server-Sent Events |

Lists take a `limit` and return a `nextCursor`. Pass it back as `cursor` to get the next page.

## Design decisions

**An event is accepted only after Kafka confirms it.** If Kafka is down, the ingestion API answers 503 and the sender retries with the same event ID. Duplicates from retries are removed later.

**Exactly-once inside Kafka, repeatable writes outside it.** Kafka Streams updates its state, output and read position in one transaction. That guarantee ends at Kafka, so the database writer may repeat a batch after a crash. Primary keys and conditional updates make the repeat harmless.

**Lateness is judged per vehicle.** Kafka Streams' built-in windows compare each event with the newest one in the whole partition, so one vehicle with a fast clock could make others look late. The processor keeps a clock for each vehicle instead. The cost is more code than the built-in windows need.

**Late events have a limit.** Statistics accept events up to 2 minutes late. Later ones are still stored in the history, but no longer change the statistics.

**A silent vehicle still gets results.** Its last window would normally never close. After 3 minutes the processor publishes provisional results, and corrects them if buffered readings arrive.

**One alert per problem.** Each alert opens at one limit and closes at an easier one, so a speed hovering around 80 km/h does not raise dozens of alerts. A unique index in PostgreSQL enforces this too.

**Paging by position.** Cursors point to the last row seen. Page numbers would skip or repeat rows whenever a new alert arrived.

**The live stream does not replay.** The dashboard loads current data on every connection and then applies newer updates. This keeps the server simple, and a missed message costs at most 30 seconds.

## Measured results

Measured on 27 December 2026 on a laptop with an Intel Core i5-10210U (4 cores, 8 threads) and 7.6 GiB of memory available to Linux, running Ubuntu 24.04 under WSL2. The simulated vehicles ran on the same laptop and competed for its CPU.

### Load test

| Sent per second | Stored per second | Median delay (ms) | 95% within (ms) | 99% within (ms) | Longest (ms) | Lost |
|---|---|---|---|---|---|---|
| 500 | 500 | 278 | 1456 | 2426 | 2470 | 0 |
| 1000 | 1000 | 295 | 1878 | 2733 | 2877 | 0 |
| 2000 | 2000 | 425 | 2070 | 2716 | 2959 | 0 |
| 4000 | 4155 | 656 | 2579 | 3041 | 3279 | 0 |

Delay runs from the event's own time until its row is written to PostgreSQL. Each rate was measured once, for 30 seconds after 10 seconds of warm-up.

- The system kept up at every rate tested. 4,000 per second is the highest rate tried, not a proven maximum
- At 4,000 per second, slightly more was stored than sent, because the system was still catching up on events from just before the measurement
- The slowest events took 2 to 3 seconds even at 500 per second. The cause has not been investigated

Repeat it with `docker compose stop`, then `scripts/load-test.sh`. The full output is in [docs/load-test-results.md](docs/load-test-results.md).

### Restart demo

`scripts/demo-restart.sh` kills the processor without warning while events are flowing, restarts it and compares the totals:

| Check | Result |
|---|---|
| Messages accepted by Kafka | 3,551, including 50 duplicates |
| Unique events | 3,501 |
| Events stored in PostgreSQL | 3,501 |
| Events counted in the statistics | 3,501 |
| Lost, or stored twice | 0 |
| Processor healthy again after | 25 seconds |

Both scripts use a temporary copy of the system, so they do not touch your data.

## Tests

```bash
./mvnw verify                                             # needs Java 21 and Docker
cd dashboard && npm ci && npm test && npm run build       # needs Node.js 22.12 or newer
```

The Java tests use real Kafka and PostgreSQL containers. One starts the processor as a separate program, kills it halfway through 30,000 events and compares the totals. [GitHub Actions](.github/workflows/ci.yml) is set up to run all tests, start the whole system and run the restart demo.

## Security

- Secrets live only in `.env`, which git ignores
- The ingestion API needs an API key, limits requests per client address, limits the request size and refuses other websites
- The query API's database connections are read-only
- The dashboard's security policy allows content only from itself and OpenStreetMap

## Limitations

- There is no login. Anyone who can use the computer can read the query API, and all services share one database user
- There is one Kafka broker and one database, so losing the disk loses the data
- Duplicates are recognised for 10 minutes. A later duplicate cannot be stored twice, but it could be counted twice if its statistics window is still open
- Alerts look only at a vehicle's newest reading. A short problem seen only in a late reading is missed
- Vehicles drive in straight lines and do not follow roads
- If Kafka or the ingestion API stops, vehicles are reported offline, because the system cannot tell the difference
- The map needs an internet connection and uses OpenStreetMap's public tile server, which is not meant for heavy use

## Next steps

- Prometheus and Grafana dashboards for the existing metrics
- A login, and a separate database user for each service
- Three Kafka brokers, and several copies of the processor
- Real road routes for the vehicles
- A tool to correct and resend dead-letter events

## Licence

[MIT](LICENSE). Map data © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright). To take your own screenshots, see [docs/screenshots.md](docs/screenshots.md).
