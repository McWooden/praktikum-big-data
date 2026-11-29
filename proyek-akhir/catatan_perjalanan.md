# Catatan Perjalanan & Log Keputusan Proyek Akhir Big Data

**Mahasiswa:** Sholahuddin Ahmad (`2505060070`)  
**Proyek:** *TidarMart Data Platform: Analitik Big Data End-to-End pada Resource Terbatas*  
**Varian Bisnis:** VARIAN 0 (NPM berakhiran `0` -> Fokus Pembatalan & Logistik, `SEED = 60070`)

Dokumen ini menjadi catatan hidup (*living log*) selama pengerjaan proyek dari awal hingga selesai—mencatat setiap keputusan teknis/bisnis, alasannya, serta temuan/kendala nyata untuk bahan **Laporan PDF**, **Slide Presentasi**, dan **Sesi Tanya Jawab dengan Dosen**.

---

## Fase 0 — Pemeriksaan Environment & Perencanaan Awal

### 1. Identifikasi Kendala Environment (Arch / CachyOS Linux)
- **Konflik Versi Java (`Java 25` vs `Java 11`):** Default sistem menunjuk ke `java-25-openjdk`, padahal Hadoop `3.4.3` dan Spark `3.5.9` membutuhkan `java-11-openjdk`.  
  *Solusi:* Mengunci `JAVA_HOME=/usr/lib/jvm/java-11-openjdk` di dalam inisialisasi PySpark (serta sudah terkunci di `hadoop-env.sh` dan `spark-env.sh`).
- **MongoDB Resmi Crash (`Illegal instruction`):** Binary `/usr/bin/mongod` gagal berjalan karena CPU tidak mendukung set instruksi **AVX** yang disyaratkan MongoDB versi baru.  
  *Solusi:* Menggunakan build custom Non-AVX **MongoDB v4.4.29** (`/home/kaky/mongodb/`) melalui `systemd` (`mongodb.service`).

### 2. Keputusan Desain yang Disepakati Saat Review Rencana
| Tahap | Keputusan yang Diambil | Alasan & Pertimbangan |
| :--- | :--- | :--- |
| **Tahap 0 (Init Spark)** | Menaruh blok `spark_init` langsung di **sel pertama `.ipynb`** (tidak tergantung file luar), dengan konfigurasi PDF Bagian 4.2 (`appName='TidarMart'`, `local[2]`, `1536m`, `shuffle.partitions=4`, `adaptive=true`). | Notebook dikumpulkan ke Google Drive, sehingga wajib *self-contained* dan portabel saat dijalankan ulang tanpa file pendamping terpisah. |
| **Tahap 0 (RAM MongoDB)** | Menyalakan `mongodb.service` **hanya saat Tahap 5**, lalu mematikannya sebelum masuk **Tahap 7 (MLlib)**. | Menghemat RAM (±0,4 GB) agar pelatihan model MLlib tidak kehabisan memori di batas `1536m`. |
| **Tahap 1 (Path HDFS)** | Menggunakan pola direktori sesuai kebiasaan pertemuan sebelumnya: **`/user/kaky/tidarmart/...`** (`raw`, `curated`, `stream_input`, `models`). | Konsisten dengan struktur `/user/$USER/...` dari Pertemuan 3–7 sekaligus memisahkan data mentah dan data bersih. |
| **Tahap 1–2 (Skema)** | Menggunakan **skema eksplisit `StructType`** untuk CSV, JSON, dan Streaming (sambil menjelaskan *trade-off* `inferSchema` yang membaca data dua kali). | Menghindari pembacaan ganda 2 juta baris CSV dan mencegah kesalahan tipe data otomatis. |
| **Tahap 2 (Outlier `qty`)** | Menggunakan **Kuantil + batas atas IQR** via `approxQuantile` *(keputusan khusus statistik)*. | Metode non-parametrik yang hemat memori di Spark dan objektif membuktikan nilai `qty = 999` berada jauh di luar rentang wajar (`1–7`). |
| **Tahap 2 (`produk.json`)** | Mempertahankan `tags` sebagai `ArrayType(StringType)` dan atribut khusus kategori sebagai kolom *nullable*, plus demo `F.explode("tags")`. | Memperlihatkan karakteristik **Variety** (data semi-terstruktur) secara nyata sebelum masuk MongoDB. |
| **Tahap 3 (Pembersihan)** | - Duplikat `order_id` (~0,5%): `dropDuplicates(["order_id"])`<br>- `qty`/`harga_satuan` `NaN` (~0,6% total): **dibuang**<br>- `harga_satuan <= 0` (~0,1%): **dibuang**<br>- Outlier `qty = 999` (~0,05%): **dibuang**<br>- `kota`: normalisasi `initcap(trim(kota))` | Proporsi data kotor tipe `NaN`/negatif/outlier sangat kecil (<1% dari ±2 juta baris). Membuangnya lebih aman dan jujur daripada mengarang atau mengimputasi harga palsu. |
| **Tahap 3 (Partisi Parquet)** | `partitionBy("bulan")` (6 partisi: Jan–Jun 2026). | Standar partisi berbasis waktu untuk tabel transaksi; mempercepat query tren bulanan dan menjaga jumlah folder tetap kecil (menghindari *small files*). |
| **Tahap 4 (Spark SQL - E)** | Menulis ulang Analisis C atau A via `createOrReplaceTempView` + membandingkan `explain()`. | *(Akan difinalkan antara Analisis C Window Function atau Analisis A Join)*. |
| **Tahap 5 (Batch MongoDB)** | Menggunakan `toLocalIterator()` + `insert_many` per **5.000 dokumen** untuk koleksi `profil_pelanggan`. | Mematuhi larangan PDF memanggil `.collect()` / `.toPandas()` pada >10.000 baris sekaligus. |
| **Tahap 6 (Streaming)** | Sumber dari **folder lokal** (staging bertahap) + **Output Mode `complete` dengan `memory` sink** (persis pola Pertemuan 10) untuk agregasi window, serta `append` file sink untuk deteksi anomali. | Eksekusi jauh lebih cepat dan stabil saat live demo di kelas; pola `complete + memory` terbukti konsisten dengan Pertemuan 10 dan memudahkan kueri `spark.sql()` untuk membuktikan penambahan data. |
| **Tahap 7 (MLlib Model 1)** | Klasifikasi Pembatalan: filter keluar status `Dikembalikan` (~3%) agar target biner bersih (`Dibatalkan=1`, `Selesai=0`), dan tangani *class imbalance* (~20% batal) dengan `weightCol` + analisis *threshold*. | Diperlukan karena Model 1 akan dimuat ulang di Tahap 8 untuk menilai risiko pembatalan pada data *streaming*. |
| **Tahap 7 (MLlib Model 2)** | Memilih **Model 2: Regresi (`lama_kirim_hari`)** dibanding opsi lain (Model 3 K-Means Clustering). | Menjaga benang merah proyek **VARIAN 0 (Fokus Pembatalan & Logistik)**: selain memprediksi risiko pembatalan (Model 1), sistem juga memprediksi estimasi lama pengiriman yang menjadi salah satu pemicu utama pembatalan. |

---

## Log Pelaksanaan (Akan Diisi Selama Eksekusi Tahap 1–8)
- *(Belum dieksekusi — menunggu persetujuan final rencana)*
