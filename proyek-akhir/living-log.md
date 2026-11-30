# Catatan Perjalanan & Log Keputusan Proyek Akhir Big Data

**Mahasiswa:** Sholahuddin Ahmad (`2505060070`)  
**Proyek:** *TidarMart Data Platform: Analitik Big Data End-to-End pada Resource Terbatas*  
**Varian Bisnis:** VARIAN 0 (NPM berakhiran `0` -> Fokus Pembatalan & Logistik, `SEED = 60070`)

Dokumen ini menjadi catatan hidup (*living log*) selama pengerjaan proyek dari awal hingga selesai—mencatat setiap keputusan teknis/bisnis, alasannya, serta temuan/kendala nyata untuk bahan **Laporan PDF**, **Slide Presentasi**, dan dokumentasi pribadi.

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
| **Tahap 3 (Pembersihan)** | - Duplikat `order_id` (~0,5%): `dropDuplicates(["order_id"])`<br>- `qty`/`harga_satuan` `NaN` (~0,6% total): **dibuang (Opsi 3A)**<br>- `harga_satuan <= 0` (~0,1%): **dibuang (Opsi 3D)**<br>- Outlier `qty = 999` (~0,05%): **dibuang (Opsi 3E)**<br>- `kota`: normalisasi `initcap(trim(kota))` | Proporsi data kotor tipe `NaN`/negatif/outlier sangat kecil (<0,75% dari ±2 juta baris). Membuangnya lebih aman dan jujur daripada mengarang atau mengimputasi harga palsu. |
| **Tahap 3 (Partisi Parquet)** | `partitionBy("bulan")` (6 partisi: Jan–Jun 2026). | Standar partisi berbasis waktu untuk tabel transaksi; mempercepat query tren bulanan dan menjaga jumlah folder tetap kecil (menghindari *small files*). |
| **Tahap 4 (Spark SQL - E)** | Menulis ulang **Analisis C (Top 5 Produk per Kota)** via `createOrReplaceTempView` + membandingkan `explain()`. | Paling jelas memperlihatkan kesejajaran sintaks Window Function (`DENSE_RANK() OVER (PARTITION BY kota ...)`) antara DataFrame API dan Spark SQL. |
| **Tahap 5 (Batch MongoDB)** | Menggunakan `toLocalIterator()` + `insert_many` per **5.000 dokumen** untuk koleksi `profil_pelanggan`. | Mematuhi larangan PDF memanggil `.collect()` / `.toPandas()` pada >10.000 baris sekaligus. |
| **Tahap 6 (Streaming)** | Sumber dari **folder lokal** (staging bertahap) + **Output Mode `complete` dengan `memory` sink** (persis pola Pertemuan 10) untuk agregasi window, serta `append` file sink untuk deteksi anomali. | Eksekusi jauh lebih cepat dan stabil saat live demo di kelas; pola `complete + memory` terbukti konsisten dengan Pertemuan 10 dan memudahkan kueri `spark.sql()` untuk membuktikan penambahan data. |
| **Tahap 7 (MLlib Model 1)** | Klasifikasi Pembatalan: filter keluar status `Dikembalikan` (~3%) agar target biner bersih (`Dibatalkan=1`, `Selesai=0`), dan tangani *class imbalance* (~20% batal) dengan `weightCol` + analisis *threshold*. | Diperlukan karena Model 1 akan dimuat ulang di Tahap 8 untuk menilai risiko pembatalan pada data *streaming*. |
| **Tahap 7 (MLlib Model 2)** | Memilih **Model 2: Regresi (`lama_kirim_hari`)** dibanding opsi lain (Model 3 K-Means Clustering). | Menjaga benang merah proyek **VARIAN 0 (Fokus Pembatalan & Logistik)**: selain memprediksi risiko pembatalan (Model 1), sistem juga memprediksi estimasi lama pengiriman yang menjadi salah satu pemicu utama pembatalan. |

### 3. Catatan Brainstorming & Review Komentar Rencana (di Markdown bersama Code Editor)
Berikut rangkuman jujur dari diskusi, pertanyaan klarifikasi, dan *review* komentar pada dokumen rencana markdown bersama *code editor* (asisten AI) sebelum eksekusi:
- **MongoDB `Illegal instruction` (Non-AVX):** Awalnya muncul pertanyaan apa arti `crash (Illegal instruction)` pada `/usr/bin/mongod`. Ternyata paket MongoDB resmi Arch mewajibkan instruksi CPU **AVX** yang tidak dimiliki prosesor laptop ini. Karena sistem sudah punya build Non-AVX `MongoDB v4.4.29` (`mongodb.service`), disimpulkan hal ini tidak menghambat pengerjaan proyek dan cukup dimatikan saat Tahap 7 agar hemat RAM.
- **Portabilitas `spark_init` di Notebook:** Disarankan sendiri oleh mahasiswa agar inisialisasi Spark ditaruh langsung sebagai sel di dalam `.ipynb` (bukan bergantung pada file eksternal `spark_init.py`), karena file `.ipynb` tersebut yang akan dikumpulkan ke Google Drive.
- **Penamaan Path HDFS & Riwayat Pertemuan:** Diputuskan mengikuti pola pertemuan 3–7 (`/user/kaky/tidarmart/...`) agar konsisten. Sempat dicek juga bahwa di repo memang hanya ada `pertemuan-02`–`07`, `responsi-uts` (menggantikan Pertemuan 8/UTS), dan `pertemuan-09`–`12`.
- **Menimbang Dampak `NaN` & Harga Negatif:** Mahasiswa sempat menanyakan seberapa parah kerusakan `NaN` dan harga negatif agar bisa memutuskan dibuang atau dikoreksi, serta menanyakan gambaran isi datanya. Setelah dicek pada `generator_data_proyek.py`, total baris rusak hanya ~0,75% (±15.000 dari ±2,01 juta baris; >99,2% utuh). Mahasiswa berprinsip *"tidak berani memasukkan harga palsu"*, sehingga diputuskan **buang semua `NaN`, harga negatif, dan `qty = 999`** (Opsi 3A, 3D, 3E).
- **Metode Kuantil + IQR:** Mahasiswa belum akrab dengan istilah Kuantil + IQR, namun menyetujui penggunaannya dengan syarat diberi **komentar khusus** di notebook bahwa itu adalah keputusan statistik khusus untuk mendeteksi outlier `qty = 999`.
- **Perbedaan Partisi Parquet (`bulan` vs `kota`):** Didiskusikan efeknya terhadap *partition pruning*: `bulan` memecah menjadi 6 folder waktu (cepat untuk query tren bulanan), sedangkan `kota` memecah menjadi 8 folder kota. Dipilih `bulan`.
- **Perbedaan Opsi Streaming (Lokal vs HDFS & `complete` vs `update`/`append`):** Setelah membandingkan efek kecepatan demo dan kompatibilitas sink, dipilih sumber **folder lokal** (cepat saat live demo tanpa menunggu `hdfs dfs -put`) dan **`complete` + `memory` sink** dengan alasan kuat bahwa pola ini **persis mengikuti Pertemuan 10**.
- **Perbandingan Model 2 (Regresi) vs Model 3 (K-Means):** Setelah diperjelas perbedaan antara prediksi angka kontinu (`lama_kirim_hari`) dan pengelompokan pelanggan (`K-Means`), dipilih **Model 2 (Regresi)** karena paling relevan dengan **VARIAN 0 (Fokus Pembatalan & Logistik)**, dengan catatan komentar bahwa opsi lain tetap tersedia.
- **Pembuatan Panduan & Kerangka Kerja Mandiri (Alasan Waktu Mepet):** Karena waktu pengerjaan sangat mepet, mahasiswa meminta asisten AI menyiapkan perangkat bantu agar pengerjaan lebih terstruktur namun **tetap dikerjakan sendiri** oleh mahasiswa (sesuai aturan dosen yang melarang seluruh proyek dikerjakan oleh AI):
  - `aturan_dan_checklist.md`: pengingat larangan keras, kewajiban, dan checklist bukti/*screenshot*.
  - `startup.md`: panduan menyalakan `uv run jupyter lab`, `start-dfs.sh`, `generator_data_proyek.py`, dan manajemen `mongodb.service` Non-AVX.
  - 8 file panduan langkah per tahap (`tahap_01_hdfs.md` s/d `tahap_08_integrasi_penutup.md`).
  - 1 notebook kerangka (`2505060070_Sholahuddin Ahmad_Proyek.ipynb`) yang baru berisi sel `spark_init` mandiri dan kerangka `# TODO` untuk diisi & dieksekusi sendiri oleh mahasiswa.

---

## Log Pelaksanaan (Akan Diisi Selama Eksekusi Tahap 1–8)
- *(Belum dieksekusi — menunggu persetujuan final rencana)*
