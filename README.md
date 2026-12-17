# Tugas_DDBMS_SyifaST
# Distributed Shop — Aplikasi E-Commerce dengan Database Terdistribusi

Distributed Shop adalah aplikasi e-commerce sederhana untuk demonstrasi konsep **Distributed Database Management System (DDBMS)**. Backend dibangun menggunakan Node.js dan Express, sedangkan penyimpanan data menggunakan tiga instance PostgreSQL yang dijalankan melalui Docker Compose.

## Fitur utama

- Pengelolaan data pelanggan melalui aplikasi web (tambah, tampil, ubah, dan hapus).
- Fragmentasi horizontal data pelanggan berdasarkan `customer_id`.
- Replikasi katalog produk ke tiga shard yang dikoordinasikan oleh aplikasi.
- Single-shard query untuk mengambil satu pelanggan.
- Scatter-gather query untuk menggabungkan data pelanggan dari beberapa shard.
- Agregasi lintas shard untuk menghitung jumlah pelanggan dan total saldo.
- Transaksi perubahan produk menggunakan pola Saga, termasuk pencatatan log dan kompensasi ketika salah satu shard gagal.
- Pengujian status shard dan perilaku aplikasi ketika salah satu node tidak tersedia.

## Teknologi

- Node.js dan Express
- PostgreSQL 16
- Docker Compose
- `pg` untuk koneksi PostgreSQL
- Autocannon untuk benchmark HTTP

## Arsitektur database

Sistem menjalankan tiga container PostgreSQL:

| Node | Nama container | Port host |
|---|---|---:|
| Shard 1 | `shop-shard1` | `5433` |
| Shard 2 | `shop-shard2` | `5434` |
| Shard 3 | `shop-shard3` | `5435` |

Ketiga node menggunakan database `shopdb` dengan user `shopuser`. Backend berjalan pada port `3000` dan mengatur koneksi ke setiap shard.

### Strategi fragmentasi dan replikasi

- **Fragmentasi horizontal:** data pelanggan dialokasikan berdasarkan rumus `(customer_id - 1) % SHARD_COUNT`. Akun dan pesanan terkait pelanggan juga disimpan bersama shard pelanggan.
- **Replikasi produk:** tabel `products` tersedia pada ketiga database. Operasi tambah, ubah, dan hapus produk dikoordinasikan backend menggunakan Saga. Ini adalah replikasi pada tingkat aplikasi, bukan PostgreSQL streaming replication.
- **Pembacaan katalog:** endpoint produk membaca katalog dari Shard 1.
- **Log Saga:** riwayat perubahan katalog disimpan pada tabel `product_saga_log` di Shard 1. Tabel ini dibuat otomatis saat backend dijalankan.

## Persyaratan

- Windows 10/11 atau sistem operasi yang mendukung Docker.
- Docker Desktop dengan Docker Compose.
- Node.js 18 atau lebih baru.
- npm.

## Cara menjalankan aplikasi

Jalankan perintah berikut dari folder utama proyek (`distributed-shop`). Contoh perintah menggunakan PowerShell.

### 1. Jalankan database

```powershell
docker compose up -d
docker compose ps
```

Pastikan ketiga container berstatus `healthy` sebelum melanjutkan.

### 2. Instal dependensi

```powershell
npm install
```

### 3. Isi data awal (hanya untuk instalasi database baru)

```powershell
node seed.js 3
```

Perintah tersebut mengisi data contoh pelanggan, akun, pesanan, dan produk dengan konfigurasi tiga shard.

> **Peringatan:** `node seed.js` melakukan `TRUNCATE` pada tabel data demo di ketiga database sebelum mengisi ulang data. Jangan jalankan kembali pada database yang sudah berisi data pekerjaan atau hasil pengujian karena data yang ada akan terhapus.

### 4. Jalankan backend

```powershell
$env:SHARD_COUNT="3"
npm start
```

Backend berjalan di `http://localhost:3000`. Buka alamat tersebut melalui browser untuk menggunakan aplikasi web. Biarkan terminal backend tetap berjalan.

Untuk memeriksa backend, buka PowerShell lain dan jalankan:

```powershell
Invoke-RestMethod http://localhost:3000/health
Invoke-RestMethod http://localhost:3000/shards/status
```

## Endpoint penting

| Method | Endpoint | Keterangan |
|---|---|---|
| GET | `/health` | Memeriksa backend dan jumlah shard aktif. |
| GET | `/shards/status` | Memeriksa status koneksi setiap shard. |
| GET | `/customers/7` | Contoh single-shard query. |
| GET | `/customers` | Scatter-gather untuk mengambil data pelanggan dari shard aktif. |
| GET | `/summary/customers` | Agregasi lintas shard: jumlah pelanggan dan total saldo. |
| GET | `/customers/summary` | Alias untuk endpoint agregasi. |
| POST | `/customers` | Menambahkan pelanggan ke shard hasil perhitungan ID. |
| PUT | `/customers/:id` | Memperbarui data pelanggan pada shard terkait. |
| DELETE | `/customers/:id` | Menghapus pelanggan dan pesanan terkait pada shard terkait. |
| GET | `/products` | Membaca katalog produk dari Shard 1. |
| GET | `/products/:id` | Membaca satu produk dari Shard 1. |
| POST | `/products` | Menambahkan produk ke seluruh replika menggunakan Saga. |
| PUT | `/products/:id` | Memperbarui produk pada seluruh replika menggunakan Saga. |
| DELETE | `/products/:id` | Menghapus produk dari seluruh replika menggunakan Saga. |
| GET | `/saga-log` | Melihat riwayat transaksi Saga produk. |

## Mekanisme Saga pada produk

Perubahan produk dijalankan secara berurutan pada Shard 1, Shard 2, dan Shard 3. Backend mencatat proses pada `product_saga_log`. Jika salah satu operasi gagal, backend menjalankan tindakan kompensasi secara terbalik pada shard yang sebelumnya berhasil diproses.

Status yang dapat dicatat antara lain `STARTED`, `IN_PROGRESS`, `COMPLETED`, `COMPENSATING`, `COMPENSATED`, dan `COMPENSATION_FAILED`. Status `COMPENSATED` menunjukkan operasi utama gagal, tetapi perubahan pada shard yang sebelumnya berhasil telah berhasil dibatalkan.

## Pengujian kegagalan node

Contoh menghentikan Shard 2:

```powershell
docker compose stop shard2
```

Periksa endpoint aplikasi ketika shard tidak tersedia. Dalam pengujian proyek, scatter-gather `/customers` tidak dapat memberikan hasil lengkap karena membutuhkan shard yang dihentikan. Endpoint `/products` tetap dapat dibaca selama Shard 1 aktif karena katalog dibaca dari Shard 1.

Jalankan kembali Shard 2 setelah pengujian:

```powershell
docker compose start shard2
docker compose ps
```

## Benchmark Autocannon

Benchmark proyek menggunakan 20 koneksi selama 15 detik untuk endpoint berikut:

```powershell
npx.cmd autocannon -c 20 -d 15 http://localhost:3000/customers/7
npx.cmd autocannon -c 20 -d 15 http://localhost:3000/customers
npx.cmd autocannon -c 20 -d 15 http://localhost:3000/products
```

Untuk mengganti konfigurasi jumlah shard, hentikan backend dengan `Ctrl+C`, lalu jalankan ulang menggunakan salah satu nilai berikut:

```powershell
$env:SHARD_COUNT="1"
npm start
```

atau:

```powershell
$env:SHARD_COUNT="2"
npm start
```

atau:

```powershell
$env:SHARD_COUNT="3"
npm start
```

Jalankan benchmark dari terminal PowerShell kedua. `npx.cmd` digunakan agar pemanggilan Autocannon dapat berjalan pada PowerShell Windows yang membatasi skrip `npx.ps1`.

> **Catatan interpretasi hasil benchmark proyek:** pengujian dilakukan dengan mengubah `SHARD_COUNT` tanpa menjalankan ulang `seed.js` dan tanpa memindahkan data fisik. Data tetap berada pada penempatan awal tiga shard. Karena itu, hasil membandingkan jumlah shard yang diakses aplikasi pada dataset yang sama, bukan proses resharding dengan redistribusi data. Pada konfigurasi satu atau dua shard, endpoint `/customers` hanya mengakses shard aktif sesuai konfigurasi sehingga jumlah data yang dikembalikan dapat lebih sedikit.

### Hasil benchmark yang diperoleh

Setiap sel menampilkan *requests/second; average latency; P99 latency*.

| Endpoint | 1 shard | 2 shard | 3 shard |
|---|---|---|---|
| `/customers/7` | 3.217,8 req/s; 5,69 ms; 32 ms | 2.011,4 req/s; 9,44 ms; 16 ms | 2.005,6 req/s; 9,47 ms; 17 ms |
| `/customers` | 3.234,34 req/s; 5,68 ms; 32 ms | 1.287,54 req/s; 15,03 ms; 25 ms | 886,8 req/s; 22,04 ms; 40 ms |
| `/products` | 3.710,74 req/s; 4,94 ms; 32 ms | 2.046,67 req/s; 9,27 ms; 12 ms | 1.880,87 req/s; 10,13 ms; 16 ms |

Hasil tersebut merupakan pengukuran pada konfigurasi dan dataset pengujian proyek ini. Angka tidak boleh ditafsirkan sebagai bukti bahwa satu shard selalu lebih baik daripada sistem terdistribusi dengan distribusi data yang setara.

## Struktur proyek

```text
distributed-shop/
├── public/
│   └── index.html       # Antarmuka aplikasi web
├── db.js                # Koneksi dan pemetaan shard
├── server.js            # Backend, API, query, dan Saga produk
├── seed.js              # Pengisian data contoh awal
├── init.sql             # Struktur tabel PostgreSQL
├── docker-compose.yml   # Konfigurasi tiga container PostgreSQL
├── package.json         # Dependensi dan perintah aplikasi
├── package-lock.json    # Dibuat setelah npm install (jika tersedia)
├── .gitignore           # Berkas yang tidak diunggah ke Git
└── README.md             # Dokumentasi proyek
```

## Batasan sistem

Distributed Shop merupakan prototipe pembelajaran yang dijalankan pada satu komputer, bukan sistem produksi. Replikasi produk dikoordinasikan oleh backend secara berurutan dan bukan mekanisme replikasi native PostgreSQL. Pembacaan katalog produk menggunakan Shard 1, sehingga kegagalan Shard 1 dapat mengganggu endpoint pembacaan produk. Saga menyediakan kompensasi untuk perubahan yang sudah berhasil, tetapi kegagalan kompensasi tetap memerlukan pemeriksaan dan rekonsiliasi. Pengujian benchmark juga memiliki keterbatasan karena data tidak didistribusikan ulang saat `SHARD_COUNT` diubah.
