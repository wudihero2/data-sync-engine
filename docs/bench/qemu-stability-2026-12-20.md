# Colima qemu stability check, 20 December 2026

The qemu profile ran all five services from 11:33:05 to 12:33:08 Taipei time (3,602.76 seconds). All seven probes passed, including the initial probe and one every ten minutes. QEMU kept PID 32024. The watchdog recorded no downtime or restarts. All five containers reported zero restarts and no OOM kills throughout the window. This was a light-load check. Full integration load remains untested on this VM.

Each probe inserted 500 rows into a temporary PG table dropped at commit, counted Doris information schema tables, checked BE membership and S3 readiness, and timed three fresh SQL clients per database. PG returned 1 and reported 400 maximum connections. Oracle was healthy and returned 1 from dual. S3 returned HTTP 200 and Doris reported BE Alive at both endpoint checks.

| SELECT 1 via docker exec | Samples | Minimum ms | Median ms | Maximum ms |
|---|---:|---:|---:|---:|
| PG | 21 | 47.88 | 71.33 | 436.53 |
| Doris | 21 | 51.33 | 194.18 | 594.37 |

Timings include Docker and client startup. No comparable vz baseline was available. Host QEMU RSS ranged from 2.68 to 6.99 GiB across 121 watchdog samples including startup. The final process check showed 4,250,800 KiB (4.05 GiB) at 69 minutes 45 seconds uptime.

## Startup and recovery

* The old default VM remained stopped. The pipeline Compose file publishes on all interfaces. The temporary override in `target/qemu-loopback.yml` replaces its port lists with loopback bindings for 1521, 8030, 9030 and 8040. Reuse that override when recreating the containers. PG and S3 already use loopback.
* FE exited immediately with an empty entrypoint and 136 empty JARs. Removing only the stopped qemu FE container and its image, keeping volumes, and pulling the same 4.1.5 tag restored the entrypoint and all 647 JARs. The BE image passed inspection. BE timed out waiting for FE during setup and registered automatically after one manual start. No manual registration was needed.
* Guest swap was off. The qemu guest now persists `vm.max_map_count=2000000` in `/etc/sysctl.d/99-dse-doris.conf`. No host settings changed.
* The watchdog defaults to the default profile. For qemu it reads the instance PID file, verifies the process name, records RSS every 30 seconds, saves the selected Lima log tail on failure and restarts only that profile and its Docker services. The running watchdog logs to `/tmp/colima-watchdog.log`. The worktree diff is available via `git diff -- dev/colima-watchdog.sh` and saved in `target/qemu-watchdog.diff`. Probe samples are in `target/qemu-soak.log`.
