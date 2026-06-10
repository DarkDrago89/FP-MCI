# DustiniaDelixia Groceria — Customer Experience Analysis

> **Final Project Lab MCI 2026**  
> **Persona 2:** Customer Experience Analyst  
> **Author:** Agil Lukman Hakim Muchdi (5025241037)  
> **Departemen:** Teknik Informatika — Institut Teknologi Sepuluh Nopember  

---

## 📋 Daftar Isi
1. [Latar Belakang & Deskripsi](#-latar-belakang--deskripsi)
2. [Research Questions (Pertanyaan Penelitian)](#-research-questions-pertanyaan-penelitian)
3. [Arsitektur & Alur Data](#-arsitektur--alur-data)
4. [Tech Stack & Port Service](#-tech-stack--port-service)
5. [Struktur Proyek](#-struktur-proyek)
6. [Panduan Instalasi & Menjalankan Service](#-panduan-instalasi--menjalankan-service)
7. [Eksekusi Pipeline di Airflow](#-eksekusi-pipeline-di-airflow)
8. [Panduan Setup Dashboard Metabase](#-panduan-setup-dashboard-metabase)
9. [Katalog Dataset](#-katalog-dataset)

---

## 🌟 Latar Belakang & Deskripsi

Proyek ini bertujuan untuk menganalisis faktor-faktor penyebab stagnasi skor kepuasan pelanggan (review score) di marketplace **DustiniaDelixia Groceria** sepanjang periode 2016–2018. Menggunakan pendekatan data engineering modern, kami memproses dataset operasional berukuran besar (~1.5 juta baris data) secara otomatis dan membangun analisis analitik tingkat lanjut (NLP & Machine Learning) untuk memberikan rekomendasi operasional bagi manajemen perusahaan.

---

## ❓ Research Questions (Pertanyaan Penelitian)
1. **Tren Kepuasan:** Bagaimana tren kepuasan pelanggan (CSAT/review score) berkembang dari bulan ke bulan?
2. **Faktor Logistik:** Seberapa signifikan dampak keterlambatan pengiriman (*delivery delay*) terhadap pemberian rating buruk (1–2)?
3. **Kategori & Seller:** Kategori produk mana saja yang memiliki performa kepuasan terendah? Siapa saja seller ber-revenue tinggi dengan review buruk?
4. **Distribusi Geografis:** Apakah ada disparitas rata-rata rating review antar wilayah/provinsi di Indonesia?
5. **Analisis Sentimen (NLP):** Apa keluhan/pujian utama yang tertulis di komentar ulasan?
6. **Segmentasi Pelanggan:** Bagaimana profitabilitas dan keaktifan pelanggan berdasarkan segmentasi RFM?
7. **Prediksi Skor:** Apakah skor review dapat diprediksi secara akurat berdasarkan variabel pesanan?

---

## 🏗️ Arsitektur & Alur Data

Pipeline data end-to-end ini dibangun menggunakan arsitektur **ETL (Extract, Transform, Load)** dengan alur sebagai berikut:

```
[11 CSV Raw Files]
       │
       ▼
┌────────────────────────────────────────────────────────┐
│                   APACHE AIRFLOW                       │
│  (Orkestrator pipeline dengan 15 Task Berurutan)       │
│                                                        │
│  1. create_tables (Inisialisasi Skema Database)        │
│  2. load_* (9 task paralel memproses CSV ke Clickhouse)│
│  3. create_materialized_views (Join & Layer Semantik)  │
│  4. sentiment_analysis (NLP VADER Analisis Sentimen)   │
│  5. rfm_segmentation (Segmentasi Kuantil Pelanggan)    │
│  6. prediction_model (Gradient Boosting ML Regressor)   │
│  7. data_quality_check (Validasi Data Otomatis)        │
└────────────────────────────────────────────────────────┘
       │
       ▼
┌──────────────────────────────────┐
│         CLICKHOUSE DWH           │
│  - Penyimpanan Columnar          │
│  - 12 Tabel Fisik + 5 MVs        │
└──────────────────────────────────┘
       │
       ▼
┌──────────────────────────────────┐
│       METABASE DASHBOARD         │
│  - Visualisasi Grafik / KPI      │
│  - Analisis Kepuasan CX          │
└──────────────────────────────────┘
```

---

## 🛠️ Tech Stack & Port Service

| Komponen | Teknologi | Port Akses | Kredensial Default | Deskripsi |
| :--- | :--- | :--- | :--- | :--- |
| **Orchestrator** | Apache Airflow 2.10.5 | `http://localhost:8080` | User: `admin` / Pass: `admin` | Pengatur jadwal & alur kerja pipeline data. |
| **Data Warehouse** | ClickHouse 24.12 | `http://localhost:8123` | User: `admin` / Pass: `rahasia` | Database analitik penyimpanan kolom (*columnar store*). |
| **Visualisasi** | Metabase 0.52.10 | `http://localhost:3000` | Setup via Wizard | Pembuat dashboard grafik interaktif. |
| **Metadata DB** | PostgreSQL 13 | Internal | Diatur oleh `.env` | Database relasional untuk menyimpan konfigurasi Airflow. |

---

## 📁 Struktur Proyek

```
FinalProject_CX_Analyst/
├── docker-compose.yml          # Konfigurasi container Docker (Airflow, Clickhouse, Metabase, Postgres)
├── .env                        # File konfigurasi environment & kredensial database
├── README.md                   # File dokumentasi proyek (ini)
├── sql-metabase.sql            # Katalog query SQL untuk visualisasi di Metabase
├── data/
│   └── raw/                    # Folder tempat menyimpan 11 file CSV utama
├── dags/
│   └── cx_analysis_dag.py      # File Python DAG Airflow (Kode ETL + NLP + ML)
├── scripts/
│   └── init_clickhouse.sql     # Skema DDL tabel ClickHouse
├── airflow/
│   ├── Dockerfile              # Dockerfile kustom Airflow (install packages NLP & ML)
│   └── requirements.txt        # Daftar library Python (vaderSentiment, scikit-learn, dll.)
└── paper/
    └── paper.tex               # File laporan ilmiah format IEEE (LaTeX)
```

---

## 🚀 Panduan Instalasi & Menjalankan Service

Ikuti langkah-langkah berikut untuk menjalankan seluruh service di komputer lokal Anda:

### 1. Prasyarat Sistem
* Sudah menginstal **Docker** & **Docker Compose**.
* Alokasi minimum resource Docker: **4GB RAM** dan **5GB ruang penyimpanan**.

### 2. Jalankan Container
Buka terminal di root direktori proyek (`FinalProject_CX_Analyst`), lalu ketik perintah:
```bash
docker compose up -d --build
```
Perintah ini akan men-download image database, membuild image kustom Airflow yang dibekali dependency ML, dan menyalakan semua container di latar belakang.

### 3. Verifikasi Container Running
Pastikan semua container dalam status sehat dengan mengetik:
```bash
docker compose ps
```

---

## 📅 Eksekusi Pipeline di Airflow

1. Buka browser dan akses **`http://localhost:8080`**.
2. Masuk menggunakan username **`admin`** dan password **`admin`**.
3. Pada halaman utama Airflow, Anda akan melihat DAG bernama **`cx_analysis_pipeline`**.
4. Aktifkan DAG dengan mengklik toggle ke posisi **ON**.
5. Klik ikon **Play (▶️)** di sisi kanan untuk memicu (*Trigger*) eksekusi pipeline.
6. Tunggu sekitar 5–10 menit hingga seluruh kotak task berwarna **hijau tua** (Success).

### 📸 Tampilan Pipeline Airflow DAG
*(Silakan letakkan screenshot grafik DAG Airflow yang sukses di bawah ini)*

![Screenshot Airflow DAG](images/airflow_dag_pipeline.png)
<!-- PLACEHOLDER: Jika gambar di atas belum tersedia, ganti link "images/airflow_dag_pipeline.png" dengan path screenshot Anda -->

---

## 📊 Panduan Setup Dashboard Metabase

1. Akses halaman Metabase di **`http://localhost:3000`**.
2. Selesaikan langkah panduan inisialisasi akun administrator Anda.
3. Saat masuk ke tahap **Add Your Data** (Tambah Database), masukkan konfigurasi berikut:
   * **Database Type:** ClickHouse
   * **Display Name:** `dustinia` (atau nama lain)
   * **Host:** `clickhouse-server`
   * **Port:** `8123`
   * **Database Name:** `dustinia`
   * **Username:** `admin`
   * **Password:** `rahasia`
4. Masuk ke halaman **SQL Query** (*+ New -> SQL query*) di Metabase.
5. **PENTING:** Pastikan Anda memilih database **`dustinia`** (bukan *Sample Database*) di dropdown pojok kiri atas SQL Editor sebelum mengeksekusi query.
6. Gunakan query yang ada di file **`sql-metabase.sql`** untuk membuat masing-masing chart.
7. Simpan visualisasi-visualisasi tersebut ke dalam sebuah Dashboard bernama **Customer Experience (CX) Dashboard**.

### 📸 Tampilan Setup Database Metabase
*(Silakan letakkan screenshot pengaturan database ClickHouse Anda di Metabase di bawah ini)*

![Screenshot Metabase DB Setup](images/metabase_db_setup.png)
<!-- PLACEHOLDER: Ganti link di atas dengan screenshot konfigurasi database Anda -->

### 📸 Tampilan Dashboard Metabase yang Selesai
Berikut adalah tampilan dashboard analitis Metabase untuk Customer Experience:

![Screenshot Metabase Dashboard](images/metabase_dashboard.png)

#### 💡 Ringkasan Analisis Bisnis dari Dashboard
Berdasarkan visualisasi dashboard di atas, diperoleh beberapa poin temuan bisnis utama yang krusial untuk manajemen DustiniaDelixia Groceria:
1. **Dampak Keterlambatan Logistik (Delivery Delay):** Grafik hubungan keterlambatan pengiriman terhadap rating memperlihatkan penurunan (degradasi) kepuasan pelanggan secara eksponensial. Pesanan yang datang tepat waktu atau lebih cepat memiliki rata-rata rating **4.3 - 4.6** (sangat puas). Sebaliknya, keterlambatan pengiriman di atas 5 hari menjatuhkan rata-rata rating ke level kritis di bawah **2.0**. Hal ini menegaskan bahwa ketepatan waktu kurir logistik adalah kunci utama kepuasan pelanggan di platform ini.
2. **Distribusi Sentimen Ulasan (NLP VADER):** Hasil klasifikasi menunjukkan bahwa ulasan bernada negatif berkorelasi sangat kuat dengan keluhan mengenai keterlambatan paket (*atraso*, *demora*) dan barang yang tidak kunjung datang. Hal ini mengonfirmasi temuan kuantitatif di atas.
3. **Performa Seller Berisiko Tinggi:** Dashboard berhasil menyaring segmen seller yang memiliki volume transaksi besar namun dengan rata-rata rating ulasan yang sangat buruk (< 3.0). Kelompok seller ini memerlukan evaluasi operasional (misalnya SOP pengemasan barang) untuk mencegah ulasan negatif terus terakumulasi.
4. **Segmentasi Pelanggan (RFM):** Sebagian besar kontribusi pendapatan (*Monetary*) disokong oleh segmen pelanggan *Champions* dan *Loyal Customers* yang memiliki tingkat kepuasan tinggi. Sementara itu, segmen *At Risk* dan *Lost* memiliki tingkat keluhan keterlambatan logistik yang lebih tinggi pada riwayat transaksi mereka sebelumnya.

---

## 📁 Katalog Dataset

Dataset yang diproses di dalam pipeline ini terdiri atas 11 file CSV utama:

| Nama File | Jumlah Baris (Record) | Kolom Kunci Utama | Deskripsi |
| :--- | :--- | :--- | :--- |
| `orders.csv` | 99,441 | `order_id`, `customer_id` | Riwayat transaksi pemesanan beserta status dan log waktu pengiriman. |
| `order_reviews.csv` | 104,719 | `review_id`, `order_id` | Skor rating ulasan (1–5) dan komentar teks dari pelanggan. |
| `order_items.csv` | 112,650 | `order_id`, `product_id` | Informasi detail barang terjual, harga, dan biaya ongkos kirim (*freight*). |
| `order_payments.csv` | 103,886 | `order_id` | Metode pembayaran (credit card, voucher, dll.) dan jumlah cicilan. |
| `customers.csv` | 99,441 | `customer_id` | Detail kode pos, kota, dan provinsi pelanggan. |
| `products.csv` | 32,951 | `product_id` | Dimensi, berat, dan kategori barang. |
| `sellers.csv` | 3,095 | `seller_id` | Lokasi operasional (kota/provinsi) pihak penjual. |
| `geolocation.csv` | 1,000,163 | `geolocation_zip_code_prefix` | Koordinat latitude dan longitude berdasarkan kode pos daerah. |
| `category_translation.csv` | 71 | `product_category_name` | Tabel kamus terjemahan nama kategori produk dari Bahasa Portugis ke Bahasa Inggris. |

---

## 📝 Lisensi & Penutup
Proyek ini dibuat sebagai syarat kelulusan tugas akhir praktikum mata kuliah **Manajemen Cerdas Informasi (MCI)**, Departemen Teknik Informatika, Institut Teknologi Sepuluh Nopember (ITS), Surabaya pada tahun 2026.
