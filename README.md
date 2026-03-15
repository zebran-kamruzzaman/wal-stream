# wal-stream

A single-binary Change Data Capture (CDC) tool for Postgres. Streams every insert, update, and delete from your database to a pluggable output sink in real time — no Kafka, no Java, no infrastructure overhead.

---

## What it does

Every write to a Postgres database is recorded in the Write-Ahead Log (WAL) before it touches disk. wal-stream subscribes to that log using Postgres logical replication and decodes each change into a clean JSON event:

```json
{
  "schema": "public",
  "table": "orders",
  "operation": "UPDATE",
  "before": { "id": "1", "status": "pending", "amount": "99.99" },
  "after":  { "id": "1", "status": "shipped", "amount": "99.99" },
  "lsn": 22609152,
  "timestamp": "2026-03-15T14:15:09Z"
}
```

Events are routed to a sink of your choice — stdout, a file, a webhook, or Redis — the moment they are committed to the database.

**Use cases:**
- Keep a search index in sync with your database without polling
- Trigger downstream services when a row changes without modifying application code
- Build an audit log of every change ever made
- Replicate data to a warehouse in near real time
- Invalidate a cache the moment the underlying row changes

---

## Prerequisites

- Go 1.22+
- Postgres 10+ with `wal_level=logical`
- Docker (for the local dev database)

---

## Installation

Clone the repo and build the binary:

```bash
git clone https://github.com/zebran-kamruzzaman/wal-stream
cd wal-stream
go mod tidy
go build -o wal-stream.exe main.go
```

---

## File structure

```
wal-stream/
├── main.go
├── go.mod
├── go.sum
├── .gitignore
├── cmd/
│   ├── root.go          # Cobra root command and logger setup
│   └── start.go         # start subcommand and all CLI flags
└── internal/
    ├── replication/
    │   ├── conn.go      # Opens regular and replication connections
    │   ├── decoder.go   # Decodes pgoutput binary protocol
    │   ├── engine.go    # Main WAL streaming loop
    │   ├── event.go     # ChangeEvent type definition
    │   └── slot.go      # Creates or resumes replication slot
    ├── sink/
    │   ├── sink.go      # Sink interface
    │   ├── stdout.go    # Pretty-print JSON to terminal
    │   ├── file.go      # Append JSONL to a file
    │   ├── webhook.go   # HTTP POST with retry
    │   └── redis.go     # Redis pub/sub
    └── store/
        └── lsn.go       # SQLite-backed LSN persistence
```

---

## Local database setup

### Port conflicts on Windows

If you have a local Postgres installation, it is already occupying port 5432. Running Docker on the same port will cause wal-stream to connect to your local instance instead of Docker, which will not have `wal_level=logical` set.

Check what is running:

```powershell
Get-Service -Name postgresql*
netstat -ano | findstr :5432
```

Pick a free port (this guide uses 5434) and map Docker to it:

```bash
docker run -d --name pg-dev \
  -e POSTGRES_PASSWORD=yourpassword \
  -p 5434:5432 \
  postgres:16 postgres -c wal_level=logical
```

On Windows PowerShell use backticks for line continuation:

```powershell
docker run -d --name pg-dev `
  -e POSTGRES_PASSWORD=yourpassword `
  -p 5434:5432 `
  postgres:16 postgres -c wal_level=logical
```

### Postgres password

Windows typically requires a password when installing Postgres locally. Docker also requires one via the `POSTGRES_PASSWORD` environment variable. Use whatever password you set — just make sure it matches in every connection string you use.

### First time setup

Run these once after starting the container:

```bash
docker exec -it pg-dev psql -U postgres -c "CREATE PUBLICATION wal_stream_pub FOR ALL TABLES;"
docker exec -it pg-dev psql -U postgres -c "CREATE TABLE orders (id serial PRIMARY KEY, amount numeric, status text);"
docker exec -it pg-dev psql -U postgres -c "ALTER TABLE orders REPLICA IDENTITY FULL;"
```

`REPLICA IDENTITY FULL` makes UPDATE and DELETE events include all column values in the `before` field, not just the primary key.

---

## Running wal-stream

Always include `sslmode=disable` when connecting to a local Docker Postgres — it does not have TLS configured:

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable"
```

You should see:
```
replication slot ready
streaming started
```

---

## Sinks

### stdout (default)

Prints each event as formatted JSON to the terminal. Good for development and debugging.

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable"
```

### file

Appends one JSON event per line to a `.jsonl` file.

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable" `
  --sink file `
  --sink-path "changes.jsonl"
```

Read the file as events arrive:

```powershell
Get-Content changes.jsonl -Wait
```

### webhook

HTTP POSTs each event as JSON to any URL. Retries up to 3 times with exponential backoff on failure.

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable" `
  --sink webhook `
  --sink-url "https://webhook.site/your-unique-id"
```

Use https://webhook.site for a free live request inspector — paste your unique URL from that site as `--sink-url`.

### redis

Publishes each event as a JSON string to a Redis channel.

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable" `
  --sink redis `
  --sink-url "redis://localhost:6379" `
  --sink-channel "wal-events"
```

---

## Table filtering

Watch specific tables only. Events from all other tables are silently dropped:

```powershell
.\wal-stream.exe start `
  --postgres "postgres://postgres:yourpassword@localhost:5434/postgres?sslmode=disable" `
  --tables "orders,users"
```

Omit `--tables` or set it to `*` to watch all tables.

---

## Clean reset between sink changes

Every time you switch sinks or want to start fresh, run this sequence. Skipping it causes leftover events from the previous session to bleed through, or a stale LSN to break the stream.

**Stop wal-stream with Ctrl+C, then:**

```bash
docker exec -it pg-dev psql -U postgres -c "SELECT pg_drop_replication_slot('wal_stream');"
```

```powershell
Remove-Item wal-stream.db -ErrorAction SilentlyContinue
```

Then start wal-stream again with your new sink flags.

---

## Testing

With wal-stream running in Terminal 1, run these in Terminal 2:

```bash
# Insert
docker exec -it pg-dev psql -U postgres -c "INSERT INTO orders (amount, status) VALUES (99.99, 'pending');"

# Update — shows before and after
docker exec -it pg-dev psql -U postgres -c "UPDATE orders SET status = 'shipped' WHERE id = 1;"

# Delete — shows before with no after
docker exec -it pg-dev psql -U postgres -c "DELETE FROM orders WHERE id = 1;"

# Multiple inserts in one statement
docker exec -it pg-dev psql -U postgres -c "INSERT INTO orders (amount, status) VALUES (25.00, 'pending'), (49.99, 'pending'), (149.99, 'pending');"

# Transaction — all events arrive together
docker exec -it pg-dev psql -U postgres -c "
BEGIN;
INSERT INTO orders (amount, status) VALUES (55.00, 'pending');
UPDATE orders SET status = 'processing' WHERE amount = 55.00;
COMMIT;
"
```

### Testing LSN resume after restart

This confirms wal-stream picks up where it left off after stopping:

```bash
# 1. Start wal-stream and insert a row
docker exec -it pg-dev psql -U postgres -c "INSERT INTO orders (amount, status) VALUES (50.00, 'pending');"

# 2. Stop wal-stream with Ctrl+C

# 3. Insert another row while it is stopped
docker exec -it pg-dev psql -U postgres -c "INSERT INTO orders (amount, status) VALUES (75.00, 'pending');"

# 4. Start wal-stream again — the missed row appears immediately
```

---

## All flags

| Flag | Default | Description |
|---|---|---|
| `--postgres` | required | Postgres connection string |
| `--tables` | `*` | Comma-separated table names to watch |
| `--sink` | `stdout` | Sink type: stdout, file, webhook, redis |
| `--sink-url` | | URL for webhook or redis sink |
| `--sink-channel` | `wal-events` | Redis channel name |
| `--sink-path` | `events.jsonl` | File path for file sink |
| `--slot-name` | `wal_stream` | Replication slot name |

---

## Adding a new sink

Implement the `Sink` interface in `internal/sink/`:

```go
type Sink interface {
    Send(ctx context.Context, event replication.ChangeEvent) error
    Close() error
}
```

Then add a case for it in `buildSink()` in `cmd/start.go`.

---

## Notes

- All column values are returned as strings — pgoutput encodes everything as text
- The first event after startup may show `"lsn": 0` — this is normal, the LSN is set on the Commit message which follows the row event
- wal-stream saves the last LSN to `wal-stream.db` on every commit and on clean shutdown
- If `wal-stream.db` contains a stale LSN from a previous container, delete it before restarting
