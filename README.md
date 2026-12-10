# g2pool-observer

`g2pool-observer` is a zero-JavaScript sharechain explorer, diagnostics dashboard,
and read-only JSON API for G2Pool. It polls a G2Pool node, serves pre-rendered
cached pages, and archives shares, blocks, payouts, and five-minute telemetry in
SQLite. The explorer continues serving archived data when the upstream node is
offline.

## Build and run

Build with stable Rust and a C compiler for bundled SQLite:

```sh
cargo build --release --locked
```

Run G2Pool with its read-only Pool API enabled:

```sh
g2pool --pool-api-listen 127.0.0.1:3419
```

In another terminal, start the observer and open `http://127.0.0.1:8080`:

```sh
./target/release/g2pool-observer
```

### CLI options

- `--pool-api <URL>`: G2Pool Pool API base URL over HTTP (default: `http://127.0.0.1:3419`).
- `--http-listen <IP:PORT>`: Explorer and JSON API bind address (default: `127.0.0.1:8080`).
- `--data-dir <DIR>`: Directory for `observer.sqlite` (default: platform local data directory, such as `$XDG_DATA_HOME/g2pool-observer` or `~/.local/share/g2pool-observer` on Linux, falling back to `.g2pool-observer`).
- `-h`, `--help`: Print usage.
- `-V`, `--version`: Print version.

## JSON API

All routes use `GET` and support `ETag` / `If-None-Match` (`304 Not Modified`).
See `/api` on a running instance for response and status-code details. Health and
diagnostics endpoints report freshness as of the latest published snapshot so
unchanged polls keep stable ETags until new data, a telemetry sample, or an
upstream status change is published.

- `/api/v1/health`: Upstream freshness, sync and recovery state, and peer counts.
- `/api/v1/pool`: Pool identity, chain tips, anchor lag, difficulty, rates, and effort.
- `/api/v1/window`: PPLNS window totals and per-miner estimates.
- `/api/v1/shares`: Recent main-chain and side shares.
- `/api/v1/blocks`: Recent Grin blocks and confirmation status.
- `/api/v1/diagnostics`: Node and archive health, 1h/24h/all counters, telemetry series, and recent block effort.
- `/api/v1/miner/{account}`: Miner activity and payouts by 66-character hex account key.
- `/api/v1/share/{work_id}`: Archived share by 64-character hex work ID.
- `/api/v1/block/{id}`: Block and payouts by 64-character hex work ID, Grin block hash, or Grin height.

## SQLite archive

`observer.sqlite` uses `STRICT` tables, foreign keys, `WAL` mode, and
`synchronous = FULL`, and is permanently bound to one pool ID:

- `archive`: Pool identity, reconciled Grin head, and last persisted poll timestamp.
- `shares`, `blocks`, and `payouts`: Full sharechain, Grin block, and payout history (block confirmations are derived from `archive.native_head_height`).
- `telemetry`: Five-minute health and pool metric samples retained for 30 days.

Open the database read-only for live external queries, or use SQLite `.backup`
for a consistent online snapshot while the observer is running:

```sh
sqlite3 -readonly /path/to/observer.sqlite 'SELECT * FROM archive;'
sqlite3 -readonly /path/to/observer.sqlite '.backup observer-backup.sqlite'
```
