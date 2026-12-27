# Load test results

Written by `scripts/load-test.sh` on 2026-12-27. Do not edit by hand.

| Sent per second | Stored per second | Median delay (ms) | 95% within (ms) | 99% within (ms) | Longest (ms) | Lost | CPU |
|---|---|---|---|---|---|---|---|
| 500 | 500 | 278 | 1456 | 2426 | 2470 | 0 | 118% |
| 1000 | 1000 | 295 | 1878 | 2733 | 2877 | 0 | 326% |
| 2000 | 2000 | 425 | 2070 | 2716 | 2959 | 0 | 307% |
| 4000 | 4155 | 656 | 2579 | 3041 | 3279 | 0 | 392% |

- **Delay:** from the event's own time until its row is written to PostgreSQL
- **Duration:** 30 seconds measured per rate, after 10 seconds of warm-up
- **CPU:** one sample for all containers together, where 100% is one CPU thread
- **Load:** vehicles sending one event per second each, in batches of up to 500, without simulated faults
- **Everything ran on one computer,** including the vehicles, so they compete for the same CPU

## Hardware

- **CPU:** Intel(R) Core(TM) i5-10210U CPU @ 1.60GHz, 8 threads
- **Memory:** 7.6Gi available to Linux
- **System:** Ubuntu 24.04.5 LTS, kernel 6.18.58.1-microsoft-standard-WSL2, virtualised (wsl)
- **Docker:** 29.10.2
