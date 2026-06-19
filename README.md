# Distributed Event Processing System

Sistem pemrosesan event terdistribusi dengan jaminan **idempotent deduplication** berbasis Python, Redis Streams, dan MySQL.

## Arsitektur

```
┌─────────────┐    POST /publish    ┌──────────────────────────────────┐
│  publisher  │ ──────────────────► │          aggregator              │
│  (Python)   │                     │  FastAPI  +  3 Worker Threads    │
└─────────────┘                     └────────────┬─────────────────────┘
                                                 │ XADD              │ INSERT IGNORE
                                                 ▼                   ▼
                                       ┌──────────────┐   ┌──────────────────┐
                                       │    broker    │   │     storage      │
                                       │  Redis 7     │   │   MySQL 8.0      │
                                       │  (Streams)   │   │ (named volume)   │
                                       └──────────────┘   └──────────────────┘
```

| Service | Image | Peran |
|---|---|---|
| `aggregator` | `python:3.11-slim` | FastAPI API + 3 consumer workers |
| `publisher` | `python:3.11-slim` | Simulator event (≥35% duplikat) |
| `broker` | `redis:7-alpine` | Redis Streams message broker |
| `storage` | `mysql:8.0` | Persistent dedup store + stats |

---

## Cara Menjalankan

### Prasyarat
- Docker Desktop (atau Docker Engine + Compose plugin)
- Port 8000 tersedia

### Quick Start

```bash
# Clone / masuk ke direktori proyek
cd UASS

# Build dan jalankan semua service
docker compose up --build

# (Opsional) jalankan di background
docker compose up --build -d
```

Aggregator tersedia di: **http://localhost:8000**

### Cek Status

```bash
# Health check
curl http://localhost:8000/health

# Statistik real-time
curl http://localhost:8000/stats

# Daftar event yang diproses (topic=order.created)
curl "http://localhost:8000/events?topic=order.created"
```

### Hentikan & Hapus

```bash
# Hentikan (data tetap tersimpan di volume)
docker compose down

# Hentikan + hapus semua data (volume dihapus)
docker compose down -v
```

---

## API Endpoints

### `POST /publish`

Menerima satu atau lebih event untuk diproses.

**Request Body:**
```json
{
  "events": [
    {
      "topic": "order.created",
      "event_id": "550e8400-e29b-41d4-a716-446655440000",
      "timestamp": "2026-06-18T10:00:00+00:00",
      "source": "order-service",
      "payload": { "order_id": 123, "amount": 99.99 }
    }
  ]
}
```

**Response (202 Accepted):**
```json
{ "accepted": 1, "message": "1 event(s) accepted for processing." }
```

**Validasi:**
- Semua field wajib: `topic`, `event_id`, `timestamp`, `source`, `payload`
- `timestamp` harus format ISO8601
- Batch kosong → 422 Unprocessable Entity

---

### `GET /events?topic=<topic>`

Mengembalikan daftar event unik yang telah diproses.

**Query Parameters:**
| Parameter | Default | Deskripsi |
|---|---|---|
| `topic` | — | Filter berdasarkan topic |
| `limit` | 100 | Maksimum jumlah hasil |
| `offset` | 0 | Paginasi |

**Response (200 OK):**
```json
[
  {
    "topic": "order.created",
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "source": "order-service",
    "timestamp": "2026-06-18T10:00:00+00:00",
    "payload": { "order_id": 123 },
    "received_at": "2026-06-18 10:00:01.123456"
  }
]
```

---

### `GET /stats`

Mengembalikan statistik agregat sistem.

**Response (200 OK):**
```json
{
  "received": 25000,
  "unique_processed": 16250,
  "duplicate_dropped": 8750,
  "duplicate_rate": 0.35,
  "topics": ["inventory.updated", "order.created", "payment.done", "user.registered"],
  "uptime_seconds": 3600.5,
  "workers_active": 3
}
```

---

### `GET /health`

Liveness probe untuk Docker healthcheck.

**Response (200 healthy / 503 degraded):**
```json
{ "status": "healthy", "mysql": "ok", "redis": "ok" }
```

---

## Keputusan Desain

### Idempotency & Deduplication

**Mekanisme**: `INSERT IGNORE INTO processed_events (topic, event_id, ...)` dengan `UNIQUE KEY (topic, event_id)`.

- **Atomik**: Race condition antar worker tidak mungkin menghasilkan double-insert karena constraint di-enforce di DB level
- **Persistent**: Data di MySQL volume tetap ada meski container dihapus dan dibuat ulang
- **Scope**: Dedup berdasarkan composite `(topic, event_id)` — event_id yang sama di topic berbeda dianggap berbeda

### Transaksi & Isolation Level

**Level**: `REPEATABLE READ` (default MySQL InnoDB)

**Alasan**:
- Mencegah **dirty reads**: worker tidak membaca data uncommitted dari worker lain
- Mencegah **phantom reads** dalam satu transaksi
- `INSERT IGNORE` + unique constraint = atomik dedup tanpa explicit row-level lock
- Trade-off: write skew mungkin terjadi antar transaksi, namun dimitigasi oleh unique constraint

**Outbox Pattern**: Insert ke `processed_events` dan `outbox` dalam **satu transaksi** — jaminan at-least-once downstream delivery tanpa side-effect ganda.

### Redis Streams vs Simple List

Dipilih **Redis Streams** (`XADD`/`XREADGROUP`) karena:
- Consumer groups: setiap message hanya dikirim ke satu worker
- At-least-once delivery: pesan tidak hilang jika worker crash sebelum ACK
- Ordering: XADD memberikan monotonic ID
- Durability: `--appendonly yes` menyimpan stream ke disk

### Stats Counter Anti-Pattern

Counter menggunakan:
```sql
UPDATE stats_counter SET value = value + 1 WHERE key_name = 'received';
```
**Bukan** read-modify-write (`SELECT value; value+1; UPDATE`), sehingga bebas **lost-update** di bawah concurrent workers.

### Ordering

Ordering **per-stream** dijamin oleh Redis (XADD monotonic). Namun dengan 3 consumer workers, **global ordering** across topics tidak dijamin — ini didokumentasikan sebagai trade-off desain. Jika diperlukan strict global ordering, gunakan single-partition stream + single consumer.

---

## Persistensi & Volumes

| Volume | Mount Path | Isi |
|---|---|---|
| `mysql_data` | `/var/lib/mysql` | InnoDB tablespace: `processed_events`, `outbox`, `stats_counter` |
| `redis_data` | `/data` | Redis AOF log + RDB snapshot |

**Bukti persistensi**:
```bash
# 1. Jalankan sistem, kirim beberapa event
docker compose up -d

# 2. Hapus HANYA container storage (bukan volume!)
docker compose stop storage
docker compose rm -f storage

# 3. Jalankan ulang — data masih ada
docker compose up storage -d

# 4. Cek GET /events — event sebelumnya masih ada
curl http://localhost:8000/events
```

---

## Tests

### Menjalankan Tests

```bash
# Install dependencies test
pip install -r tests/requirements-test.txt

# Jalankan semua tests (offline, tanpa Docker)
pytest

# Dengan coverage report
pytest --cov=app --cov-report=term-missing

# Jalankan test tertentu
pytest tests/test_dedup.py -v
pytest tests/test_concurrency.py -v
```

### Daftar Tests (37 tests)

| File | Test | Deskripsi |
|---|---|---|
| `test_publish.py` | `test_valid_single_event` | Single event valid → 202 |
| `test_publish.py` | `test_valid_batch_events` | Batch 10 events → accepted=10 |
| `test_publish.py` | `test_validation_errors` | Multiple validation error cases → 422 |
| `test_publish.py` | `test_health_endpoint_returns_200` | GET /health → 200/503 |
| `test_dedup.py` | `test_new_event_is_inserted` | First occurrence → inserted |
| `test_dedup.py` | `test_duplicate_events_handling` | Multiple duplicate edge cases → dropped/False |
| `test_dedup.py` | `test_same_event_id_different_topic` | Different topic → distinct events |
| `test_dedup.py` | `test_outbox_atomicity` | Outbox row created for new, skipped for dups |
| `test_stats.py` | `test_stats_endpoint_behavior` | Stats counters, rates, topics list, and uptime |
| `test_events.py` | `test_events_endpoint_behavior` | GET /events filtering and schema fields |
| `test_concurrency.py` | `test_concurrent_same_event_id` | 10 threads, 1 processed (race condition check) |
| `test_concurrency.py` | `test_concurrent_stats_no_lost_updates` | 50 threads, atomic increment check |
| `test_concurrency.py` | `test_high_load_throughput` | 1000 events stress test & throughput check |
| `test_persistence.py` | `test_dedup_persists_after_db_reconnect` | Dup detected after container reconnect |
| `test_persistence.py` | `test_multiple_events_persist_after_reconnect` | Multiple events survive reconnect |

---

## Performa

Publisher dikonfigurasi untuk mengirim **25.000 events** dengan **35% duplikat**:
- Expected `unique_processed` ≈ 16.250
- Expected `duplicate_dropped` ≈ 8.750
- Throughput target: >500 events/second

Lihat laporan lengkap: [report.md](./report.md)

---

## Environment Variables

### Aggregator
| Variable | Default | Deskripsi |
|---|---|---|
| `MYSQL_HOST` | `storage` | MySQL hostname |
| `MYSQL_PORT` | `3306` | MySQL port |
| `MYSQL_USER` | `appuser` | MySQL username |
| `MYSQL_PASSWORD` | `apppass` | MySQL password |
| `MYSQL_DATABASE` | `eventsdb` | Database name |
| `REDIS_HOST` | `broker` | Redis hostname |
| `REDIS_PORT` | `6379` | Redis port |
| `NUM_WORKERS` | `3` | Consumer worker threads |
| `WORKER_BATCH_SIZE` | `10` | Messages per worker poll |

### Publisher
| Variable | Default | Deskripsi |
|---|---|---|
| `TARGET_URL` | `http://aggregator:8080/publish` | Aggregator endpoint |
| `TOTAL_EVENTS` | `25000` | Total events to send |
| `BATCH_SIZE` | `20` | Events per request |
| `DELAY_MS` | `10` | Delay between batches (ms) |
| `DUPLICATE_RATIO` | `0.35` | Fraction of duplicate events |
| `TOPICS` | `order.created,...` | Comma-separated topic list |

---

## Struktur Proyek

```
UASS/
├── aggregator/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py       # FastAPI app + endpoints
│       ├── config.py     # Env vars
│       ├── database.py   # MySQL pool + DDL + init
│       ├── schemas.py    # Pydantic models
│       ├── broker.py     # Redis Streams client
│       ├── consumer.py   # Worker threads + dedup logic
│       └── stats.py      # Atomic counter operations
├── publisher/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py       # Publisher loop
│       └── config.py     # Env vars
├── tests/
│   ├── conftest.py           # Fixtures (SQLite + FakeRedis)
│   ├── test_publish.py       # 8 tests
│   ├── test_dedup.py         # 7 tests
│   ├── test_stats.py         # 8 tests
│   ├── test_events.py        # 6 tests
│   ├── test_concurrency.py   # 4 tests
│   ├── test_persistence.py   # 2 tests
│   └── requirements-test.txt
├── docker-compose.yml
├── pytest.ini
├── README.md
└── report.md
```

---

## Video Demo

> Link video demo akan dicantumkan di sini setelah perekaman.

Topik yang dicakup dalam video:
1. Arsitektur multi-service dan alasan desain
2. `docker compose up --build` dan semua service healthy
3. POST /publish — single dan batch event
4. Pengiriman duplikat + bukti `GET /stats` → `duplicate_dropped` naik
5. Demonstrasi konkurensi (10 threads → 1 processed)
6. `GET /events` dan `GET /stats` before/after
7. Crash container storage → recreate → data masih ada (persistensi)
8. Keamanan jaringan: broker & storage tidak punya port eksternal
9. Menjalankan test suite: `pytest -v`
