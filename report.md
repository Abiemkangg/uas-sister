# LAPORAN TUGAS BESAR SISTEM TERDISTRIBUSI
## Event Processing Pipeline dengan Idempotent Deduplication

**Oleh:** [Nama Anda / Kelompok]  
**Mata Kuliah:** Sistem Terdistribusi  
**Teknologi:** Python (FastAPI), Redis Streams (Broker), MySQL 8.0 (Storage), Docker Compose  

---

### Daftar Bab
*   [Bab 1: Karakteristik Sistem Terdistribusi](#bab-1-karakteristik-sistem-terdistribusi)
*   [Bab 2: Arsitektur Sistem (Publish-Subscribe & Microservices)](#bab-2-arsitektur-sistem-publish-subscribe--microservices)
*   [Bab 3: Komunikasi Antar Komponen](#bab-3-komunikasi-antar-komponen)
*   [Bab 4: Penamaan Terdistribusi (Topic & Event ID)](#bab-4-penamaan-terdistribusi-topic--event-id)
*   [Bab 5: Waktu dan Ordering (Logical/Monotonic Ordering & Out-of-Order)](#bab-5-waktu-dan-ordering-logicalmonotonic-ordering--out-of-order)
*   [Bab 6: Toleransi Kegagalan (Crash, Retry, Backoff, Graceful Restart)](#bab-6-toleransi-kegagalan-crash-retry-backoff-graceful-restart)
*   [Bab 7: Konsistensi dan Replikasi (Idempotency & Deduplication)](#bab-7-konsistensi-dan-replikasi-idempotency--deduplication)
*   [Bab 8: Transaksi Terdistribusi (ACID & Isolation Level)](#bab-8-transaksi-terdistribusi-acid--isolation-level)
*   [Bab 9: Kontrol Konkurensi & Idempotent Upsert](#bab-9-kontrol-konkurensi--idempotent-upsert)
*   [Bab 10: Keamanan Sistem Terdistribusi (Isolasi Jaringan)](#bab-10-keamanan-sistem-terdistribusi-isolasi-jaringan)
*   [Bab 11: Sistem Berkas & Penyimpanan Terdistribusi (Persistensi)](#bab-11-sistem-berkas--penyimpanan-terdistribusi-persistensi)
*   [Bab 12: Koordinasi Terdistribusi & Orchestration](#bab-12-koordinasi-terdistribusi--orchestration)
*   [Bab 13: Sistem Berbasis Web & Observability](#bab-13-sistem-berbasis-web--observability)
*   [Referensi Akademik](#referensi-akademik)

---

### Bab 1: Karakteristik Sistem Terdistribusi

Sistem terdistribusi memiliki tiga karakteristik utama: **tidak ada memori bersama (shared memory)**, **tidak ada jam global tunggal (shared clock)**, dan **kemungkinan kegagalan independen (independent failures)**. 

Pada proyek ini, karakteristik tersebut terwujud melalui pemisahan peran secara fisik dan logis antar service. Aggregator, Broker (Redis), Storage (MySQL), dan Publisher berjalan sebagai container mandiri. Hambatan utama dalam sistem ini adalah menjaga agar pemrosesan data tetap konsisten meskipun event dikirim secara berulang melalui jaringan yang tidak andal (fallible network). Kehadiran database terpusat (MySQL) yang terisolasi membantu sebagai *single source of truth* untuk menegakkan konsistensi data terdistribusi tanpa bergantung pada memori bersama antar-worker.

---

### Bab 2: Arsitektur Sistem (Publish-Subscribe & Microservices)

Sistem ini mengadopsi arsitektur **Microservices** yang dikombinasikan dengan pola komunikasi **Publish-Subscribe (Event-Driven)** untuk decoupling secara temporal dan spasial.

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
                                       └──────────────┘   └──────────────────┘
```

1.  **Publisher (Event Simulator):** Berperan mensimulasikan beban kerja tinggi dengan mengirimkan batch event (25.000 total event) yang sengaja disisipi data duplikat (35% duplicate ratio).
2.  **Aggregator (FastAPI):** Berperan sebagai API Gateway sekaligus produser ke Redis Stream. Ia menerima HTTP POST dari publisher, melakukan validasi schema, dan langsung mendorong data ke Broker dengan latensi rendah.
3.  **Broker (Redis Streams):** Menyediakan mekanisme messaging *publish-subscribe* dengan consumer group yang mendistribusikan event secara adil (*fair dispatching*) kepada worker thread.
4.  **Storage (MySQL):** Berperan mengamankan status event secara persisten.

---

### Bab 3: Komunikasi Antar Komponen

Komunikasi antar service dalam sistem terdistribusi ini dibagi menjadi dua kategori:
1.  **Komunikasi Sinkron (Synchronous):** Terjadi antara *Publisher* dan *Aggregator* menggunakan protokol **HTTP/1.1 REST API** (POST `/publish`). Request ini memblokir sementara eksekusi publisher hingga aggregator membalas dengan status `202 Accepted` atau `422 Unprocessable Entity` setelah memvalidasi skema data.
2.  **Komunikasi Asinkron (Asynchronous):** Terjadi antara *Aggregator*, *Redis*, dan *Worker* melalui **Redis Serialization Protocol (RESP)**. Aggregator memanggil perintah `XADD` secara asinkron tanpa menunggu database selesai memproses. Worker thread kemudian melakukan pooling asinkron menggunakan perintah `XREADGROUP` untuk mengonsumsi data secara non-blocking.

---

### Bab 4: Penamaan Terdistribusi (Topic & Event ID)

Untuk mengidentifikasi entitas unik dalam ruang terdistribusi, digunakan skema penamaan berbasis **Composite Identifier** yang tersusun dari kombinasi `(topic, event_id)`:
*   `topic`: Mengelompokkan event secara logis berdasarkan konteks bisnisnya (misal: `order.created`, `payment.done`).
*   `event_id`: Berupa string UUIDv4 unik secara global yang di-generate oleh pembuat event pertama kali.

Dengan menggunakan kombinasi `(topic, event_id)` sebagai kunci unik primer, sistem dapat menjamin keunikan identitas event global di database. Event yang memiliki `event_id` yang sama tetapi dikirim ke `topic` berbeda akan tetap dianggap sebagai dua event yang berbeda, sedangkan event dengan `topic` dan `event_id` yang sama persis akan terdeteksi sebagai duplikat dan di-drop.

---

### Bab 5: Waktu dan Ordering (Logical/Monotonic Ordering & Out-of-Order)

Dalam sistem terdistribusi, menyelaraskan waktu fisik (physical clock) sangatlah sulit dan tidak akurat. Oleh karena itu, kita mengandalkan **Logical/Monotonic Ordering** yang disediakan secara native oleh Redis Streams.

Setiap event yang masuk ke stream akan diberikan ID berupa `<timestamp_milidetik>-<sequence_number>` (misalnya `1781290382000-0`). ID ini dijamin selalu bertambah secara monotonik (*monotonically increasing*).
Karena worker berjalan secara paralel (3 thread), pemrosesan aktual ke MySQL bisa mengalami *out-of-order* (event A didepankan dibanding event B). Sistem ini toleran terhadap masalah ini karena penegakan idempotensi tidak bergantung pada urutan waktu fisik, melainkan murni pada keberadaan entitas kunci unik `(topic, event_id)` di database MySQL.

---

### Bab 6: Toleransi Kegagalan (Crash, Retry, Backoff, Graceful Restart)

Sistem ini didesain tangguh menghadapi kegagalan parsial (*partial failure*):
*   **Retry & Backoff:** Jika Aggregator mengalami overload atau Redis mati, HTTP POST dari Publisher akan gagal dan Publisher akan melakukan retry dengan metode backoff.
*   **At-Least-Once Delivery & ACK:** Worker hanya akan mengirimkan sinyal `XACK` (Acknowledgment) ke Redis **setelah** transaksi database MySQL berhasil committed. Jika worker crash atau koneksi mati di tengah jalan sebelum melakukan `XACK`, Redis akan menandai status event sebagai *Pending* dan setelah restart, worker lain akan melakukan claim ulang untuk memprosesnya kembali.
*   **Graceful Restart:** Menggunakan sinyal `Event` threading Python agar worker thread dapat menyelesaikan transaksi aktifnya terlebih dahulu sebelum mematikan diri secara aman (*graceful shutdown*).

---

### Bab 7: Konsistensi dan Replikasi (Idempotency & Deduplication)

Sistem menjamin **Eventual Consistency** antara data yang dikirim dan data yang disimpan.
Untuk mencapainya, logika deduplikasi yang diterapkan wajib bersifat **Idempotent** (menjalankan operasi berkali-kali memberikan hasil akhir yang sama dengan menjalankan satu kali):

```sql
-- Query Dialect MySQL yang diterapkan secara asinkron di Worker
INSERT IGNORE INTO processed_events (topic, event_id, source, timestamp, payload)
VALUES (:topic, :event_id, :source, :timestamp, :payload)
```
Operasi di atas dijalankan langsung oleh database engine MySQL. Jika baris berhasil di-insert (`rowcount == 1`), event diklasifikasikan sebagai data baru. Jika gagal akibat tabrakan kunci unik (`rowcount == 0`), database mengabaikan baris tersebut secara aman tanpa melempar error crash, mematikan pemrosesan, atau menduplikasi data.

---

### Bab 8: Transaksi Terdistribusi (ACID & Isolation Level)

Setiap worker mengeksekusi transaksinya di MySQL dengan jaminan properti ACID (Atomicity, Consistency, Isolation, Durability) yang kuat menggunakan isolation level **REPEATABLE READ**:
*   **Atomicity via Outbox Pattern:** Penulisan data ke tabel `processed_events` (audit log) dan penulisan data ke tabel `outbox` (untuk dispatch hilir) disatukan dalam **satu transaksi database tunggal**.
*   **Isolation (REPEATABLE READ):** Memastikan bahwa pembacaan data statistik atau pengecekan baris terisolasi dari dirty reads oleh worker paralel lain. Kombinasi REPEATABLE READ dan unique constraint MySQL memastikan tidak ada dua worker paralel yang bisa menyisipkan event duplikat yang sama secara bersamaan.

---

### Bab 9: Kontrol Konkurensi & Idempotent Upsert

Kontrol konkurensi diimplementasikan secara optimistik menggunakan unique constraints MySQL untuk menghindari deadlock dan row locks (`SELECT ... FOR UPDATE`) yang lambat:
*   **Conflict Resolution:** Konflik konkurensi langsung diselesaikan di tingkat database engine lewat skema `INSERT IGNORE` (Upsert tanpa modifikasi).
*   **Anti Lost-Update pada Statistik:** Untuk mencegah hilangnya nilai counter statistik saat di-update oleh banyak thread secara bersamaan, query SQL didesain secara atomik:
    ```sql
    UPDATE stats_counter SET value = value + :amount WHERE key_name = :key
    ```
    Pendekatan ini menjamin nilai counter selalu akurat terakumulasi secara konkuren tanpa risiko overwrite dari thread lain.

---

### Bab 10: Keamanan Sistem Terdistribusi (Isolasi Jaringan)

Keamanan komunikasi antar service diperketat menggunakan isolasi jaringan virtual Docker Compose:
*   **Isolasi Jaringan:** Hanya port API Gateway (`uts_aggregator`) pada port `8000` yang diekspos ke jaringan publik (host machine).
*   **Internal Communication:** Broker (`uts_broker`) dan Storage (`uts_storage`) sama sekali tidak membuka port publik (tidak menggunakan instruksi `ports`). Mereka hanya dapat diakses secara lokal oleh kontainer sesama anggota network `appnet` (bridge network) menggunakan autentikasi password aman.
*   **Least Privilege:** Semua kontainer Python dijalankan menggunakan user non-root (`appuser`) untuk mencegah eksploitasi shell kontainer ke mesin host.

---

### Bab 11: Sistem Berkas & Penyimpanan Terdistribusi (Persistensi)

Durabilitas data dalam sistem terdistribusi ini dijamin melalui konfigurasi *Named Volumes* yang dipetakan langsung ke sistem berkas host:
*   `mysql_data` dipetakan ke `/var/lib/mysql` untuk menyimpan seluruh tabel data, audit log, outbox, dan counter statistik.
*   `redis_data` dipetakan ke `/data` dengan opsi durabilitas AOF (`appendonly yes` & `appendfsync everysec`) dan RDB Snapshot (`save 60 1`).

Pengujian crash membuktikan bahwa ketika container MySQL di-stop dan dihapus secara total (`docker compose rm`), data kembali utuh saat container baru dinyalakan. Ini membuktikan persistensi data terdistribusi terjamin di luar siklus hidup kontainer itu sendiri.

---

### Bab 12: Koordinasi Terdistribusi & Orchestration

Koordinasi startup dan siklus hidup service diatur menggunakan Docker Compose Orchestrator:
*   **Dependency Order:** Kontainer aggregator bergantung pada broker dan storage.
*   **Liveness & Readiness Sync:** Menggunakan mekanisme `depends_on` dengan `condition: service_healthy`. Sebelum aggregator menyala, ia akan menunggu healthcheck database (`mysqladmin ping`) dan broker (`redis-cli ping`) sukses. Hal ini mencegah kegagalan inisialisasi koneksi saat kontainer dinyalakan serentak.

---

### Bab 13: Sistem Berbasis Web & Observability

Observabilitas sistem dipantau secara ketat untuk memberikan wawasan kesehatan runtime:
*   **HTTP Endpoint `/health`:** Menyediakan status kesehatan database dan broker secara langsung.
*   **HTTP Endpoint `/stats`:** Menyediakan visualisasi metrik sistem yang mencakup:
    *   `received`: Total event masuk.
    *   `unique_processed` & `duplicate_dropped`: Event sukses vs dibuang.
    *   `duplicate_rate`: Persentase efektivitas deduplikasi.
    *   `uptime_seconds` & `workers_active`: Kondisi runtime aggregator.
*   **Structured Logging:** Perekaman aktivitas secara terstruktur memudahkan pemantauan dan audit log terdistribusi.

---

### Referensi Akademik

1.  Tanenbaum, A. S., & Van Steen, M. (2017). *Distributed systems: Principles and paradigms* (3rd ed.). Pearson Education.
2.  Kleppmann, M. (2017). *Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems*. O'Reilly Media.
3.  MySQL Documentation. (2026). *InnoDB Transaction Isolation Levels*. https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html
4.  Redis Documentation. (2026). *Redis Streams Introduction*. https://redis.io/docs/data-types/streams/
