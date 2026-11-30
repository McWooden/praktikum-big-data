# Catatan Perjalanan & Log Keputusan Proyek Akhir Big Data

**Mahasiswa:** Sholahuddin Ahmad (`2505060070`)  
**Proyek:** *TidarMart Data Platform: Analitik Big Data End-to-End pada Resource Terbatas*  
**Varian Bisnis:** VARIAN 0 (NPM berakhiran `0` -> Fokus Pembatalan & Logistik, `SEED = 60070`)

Dokumen ini menjadi catatan hidup (*living log*) kronologis selama pengerjaan proyek—mencatat alur persiapan, keputusan teknis/bisnis, pertanyaan klarifikasi beserta waktu (`WIB`), serta kendala nyata untuk bahan **Laporan PDF**, **Slide Presentasi**, dan dokumentasi pribadi.

---

## Fase 0 — Persiapan, Perencanaan, & Kerangka Kerja

### 1. [2026-11-26, 07:45–08:22 WIB] Persiapan Project & Cek Environment (`/plan`)
Huddin memulai diskusi proyek akhir, menetapkan `NPM = 2505060070` (`SEED = 60070`, `VARIAN = 0`), dan meminta pengecekan *environment* serta penyusunan draf rencana lengkap beserta opsi-opsi di tiap tahap.
- **Temuan Kendala Environment (Arch / CachyOS Linux):**
  - **Konflik Versi Java (`Java 25` vs `Java 11`):** Default sistem menunjuk ke `java-25-openjdk`, padahal Hadoop `3.4.3` dan Spark `3.5.9` membutuhkan `java-11-openjdk`.  
    *Solusi:* Mengunci `JAVA_HOME=/usr/lib/jvm/java-11-openjdk` di dalam inisialisasi PySpark (serta sudah terkunci di `hadoop-env.sh` dan `spark-env.sh`).
  - **MongoDB Resmi Crash (`Illegal instruction`):** Binary `/usr/bin/mongod` gagal berjalan karena CPU tidak mendukung set instruksi **AVX** yang disyaratkan MongoDB versi baru.  
    *Solusi:* Menggunakan build custom Non-AVX **MongoDB v4.4.29** (`/home/kaky/mongodb/`) melalui `systemd` (`mongodb.service`).
- **Hasil:** Terbentuknya draf rencana awal (`implementation_plan.md`) yang memetakan seluruh opsi teknis dari Tahap 0 hingga Tahap 8.

### 2. [2026-11-30, 06:12 WIB] Review Rencana, Diskusi Opsi, & Keputusan Desain
Huddin me-*review* draf rencana dan memberikan komentar/pertanyaan klarifikasi sebelum eksekusi:
- **MongoDB Non-AVX:** Menanyakan arti `crash (Illegal instruction)`, lalu menyimpulkan hal ini tidak menghambat proyek karena sudah ada `mongodb.service` Non-AVX `v4.4.29`.
- **Portabilitas `spark_init`:** Huddin menyarankan agar inisialisasi Spark ditaruh langsung sebagai sel di dalam `.ipynb` agar portabel saat dikumpulkan ke Google Drive.
- **Path HDFS & Riwayat Pertemuan:** Diputuskan mengikuti pola pertemuan 3–7 (`/user/kaky/tidarmart/...`). Dicek juga bahwa repo berisi `pertemuan-02`–`07`, `responsi-uts` (Pertemuan 8/UTS), dan `pertemuan-09`–`12`.
- **Dampak `NaN` & Harga Negatif:** Menanyakan seberapa parah kerusakan datanya. Setelah dicek di `generator_data_proyek.py`, total baris rusak hanya ~0,75% (±15.000 dari ±2,01 juta baris; >99,2% utuh). Huddin berprinsip *"tidak berani memasukkan harga palsu"*, sehingga diputuskan membuang seluruh `NaN`, harga negatif, dan `qty = 999`.
- **Kuantil + IQR:** Menyetujui metode Kuantil + IQR untuk deteksi outlier `qty = 999` dengan syarat diberi komentar khusus di notebook.
- **Partisi Parquet, Streaming, & Model ML:** Setelah membandingkan efek masing-masing opsi, dipilih `partitionBy("bulan")`, streaming dari folder lokal dengan mode `complete` + `memory` sink (mengikuti pola Pertemuan 10), dan **Model 2 (Regresi `lama_kirim_hari`)** agar selaras dengan **VARIAN 0**.

**Ringkasan Keputusan Desain yang Dikunci:**
| Tahap | Keputusan yang Diambil | Alasan & Pertimbangan |
| :--- | :--- | :--- |
| **Tahap 0 (Init Spark)** | Blok `spark_init` langsung di **sel pertama `.ipynb`** dengan konfigurasi PDF Bagian 4.2 (`appName='TidarMart'`, `local[2]`, `1536m`, `shuffle.partitions=4`, `adaptive=true`). | Notebook dikumpulkan ke Google Drive, sehingga wajib *self-contained* dan portabel. |
| **Tahap 0 (RAM MongoDB)** | Menyalakan `mongodb.service` **hanya saat Tahap 5**, lalu mematikannya sebelum **Tahap 7 (MLlib)**. | Menghemat RAM (±0,4 GB) agar pelatihan model MLlib aman di batas `1536m`. |
| **Tahap 1 (Path HDFS)** | **`/user/kaky/tidarmart/...`** (`raw`, `curated`, `stream_input`, `models`). | Konsisten dengan struktur `/user/$USER/...` dari Pertemuan 3–7. |
| **Tahap 1–2 (Skema)** | **Skema eksplisit `StructType`** untuk CSV, JSON, dan Streaming (plus penjelasan *trade-off* `inferSchema`). | Menghindari pembacaan ganda 2 juta baris CSV dan mencegah kesalahan tipe data. |
| **Tahap 2 (Outlier `qty`)** | **Kuantil + batas atas IQR** via `approxQuantile` *(keputusan khusus statistik)*. | Hemat memori di Spark dan objektif membuktikan `qty = 999` adalah outlier ekstrem. |
| **Tahap 2 (`produk.json`)** | Mempertahankan `tags` sebagai `ArrayType(StringType)` dan atribut kategori sebagai kolom *nullable* + demo `F.explode("tags")`. | Memperlihatkan karakteristik **Variety** secara nyata sebelum masuk MongoDB. |
| **Tahap 3 (Pembersihan)** | `dropDuplicates(["order_id"])`, buang `NaN` (Opsi 3A), buang `harga <= 0` (Opsi 3D), buang outlier `qty = 999` (Opsi 3E), normalisasi `initcap(trim(kota))`. | Data rusak <0,75%; membuangnya lebih aman dan jujur daripada mengarang harga palsu. |
| **Tahap 3 (Partisi Parquet)** | `partitionBy("bulan")` (6 partisi: Jan–Jun 2026). | Standar partisi berbasis waktu untuk tabel transaksi; mempercepat query tren bulanan. |
| **Tahap 4 (Spark SQL - E)** | Menulis ulang **Analisis C (Top 5 Produk per Kota)** via `createOrReplaceTempView` + membandingkan `explain()`. | Memperlihatkan kesejajaran sintaks Window Function DataFrame API vs Spark SQL. |
| **Tahap 5 (Batch MongoDB)** | `toLocalIterator()` + `insert_many` per **5.000 dokumen** untuk `profil_pelanggan`. | Mematuhi larangan PDF memanggil `.collect()` / `.toPandas()` pada >10.000 baris sekaligus. |
| **Tahap 6 (Streaming)** | Sumber **folder lokal** + **Output Mode `complete` dengan `memory` sink** (pola Pertemuan 10) untuk agregasi window, dan `append` file sink untuk anomali. | Cepat dan stabil saat live demo; memudahkan kueri `spark.sql()` untuk membuktikan penambahan data. |
| **Tahap 7 (MLlib Model 1)** | Klasifikasi Pembatalan: filter keluar `Dikembalikan`, tangani *class imbalance* (~20% batal) dengan `weightCol` + analisis *threshold*. | Diperlukan karena Model 1 dimuat ulang di Tahap 8 untuk menilai risiko pembatalan *real-time*. |
| **Tahap 7 (MLlib Model 2)** | **Model 2: Regresi (`lama_kirim_hari`)** dibanding Model 3 (K-Means). | Menjaga benang merah **VARIAN 0 (Fokus Pembatalan & Logistik)**. |

### 3. [2026-11-30, 06:21–06:43 WIB] Penyusunan Aturan, Panduan, & Kerangka Kerja Mandiri
- **06:21 WIB:** Huddin meminta dibuatkan `aturan_dan_checklist.md` berisi larangan keras, kewajiban, dan *checklist* bukti/*screenshot* agar tetap patuh sepanjang pengerjaan.
- **06:38–06:43 WIB (Alasan Waktu Mepet):** Karena waktu pengerjaan sangat mepet, Huddin meminta asisten AI menyiapkan perangkat bantu agar pengerjaan lebih terstruktur namun **tetap dikerjakan sendiri** oleh Huddin (sesuai aturan dosen yang melarang seluruh proyek dikerjakan oleh AI):
  - `startup.md`: panduan menyalakan `uv run jupyter lab`, `start-dfs.sh`, `generator_data_proyek.py`, dan manajemen `mongodb.service` Non-AVX.
  - 8 file panduan langkah per tahap (`tahap_01_hdfs.md` s/d `tahap_08_integrasi_penutup.md`).
  - 1 notebook kerangka (`2505060070_Sholahuddin Ahmad_Proyek.ipynb`) yang baru berisi sel `spark_init` mandiri dan kerangka `# TODO` untuk diisi & dieksekusi sendiri oleh Huddin.

### 4. [2026-11-30, 07:46 WIB] Klarifikasi Teknis Awal
- **Klarifikasi Nilai `SEED = 60070`:** Huddin menanyakan mengapa `SEED` di notebook tertulis `60070` dan bukan NPM penuh `2505060070`. Dijelaskan bahwa `generator_data_proyek.py` menghitung `SEED = int(NPM) % 1_000_000` (mengambil 6 digit terakhir NPM), sehingga `2505060070 % 1_000_000 = 60070`.

---

## Log Pelaksanaan (Akan Diisi Selama Eksekusi Tahap 1–8)
- *(Belum dieksekusi — siap mulai dari Tahap 0 & Tahap 1)*

## [2026-11-30 07:55 WIB] — Pertanyaan & Aturan Pencatatan Otomatis
- **Pertanyaan:** Bagaimana agar setiap pertanyaan dan diskusi selalu dicatat otomatis ke `living-log.md` beserta waktunya?
- **Keputusan/Solusi:**
  1. Di sesi ini, saya selalu menerima waktu lokal terbaru di metadata setiap giliran, jadi saya akan langsung menambahkan (*append*) ringkasan pertanyaan & keputusan Anda ke `proyek-akhir/living-log.md`.
  2. Agar aturan ini diingat terus di percakapan baru juga, Anda bisa memakai slash command `/learn` untuk menyimpannya sebagai aturan workspace.

## [2026-11-30 07:57 WIB] — Komitmen Waktu Pengerjaan (12 Jam)
- **Catatan:** Target pengerjaan `proyek-akhir` selama **12 jam** (10 jam persiapan/asah kapak, 2 jam eksekusi).
- **Status:** Siap jalan.

## [2026-11-30 23:47 WIB] — Pertanyaan Generator Data (`generator_data_proyek.py`)
- **Pertanyaan:** Apakah generator data dieksekusi di awal atau di tahap tertentu, dan apakah sudah siap dijalankan (mengingat NPM/VARIAN)?
- **Jawaban:** Dieksekusi **sekali di awal** (Tahap 0, sebelum masuk Tahap 1 HDFS). Tidak ada bagian lain yang boleh diubah selain `NPM = "2505060070"`.

## [2026-11-30 23:52 WIB] — Milestone Tahap 0 Selesai
- **Status:** JupyterLab aktif, HDFS (`start-dfs.sh`) aktif, dan `generator_data_proyek.py` sudah dijalankan.
- **Langkah Berikutnya:** Simpan `NPM`, `SEED`, `VARIAN` ke `2505060070_Sholahuddin Ahmad_Info.txt`, lalu lanjut ke **Tahap 1 (HDFS)**.

## [2026-11-30 23:53 WIB] — Menambahkan `data_proyek/` ke `.gitignore`
- **Pertanyaan:** Apakah `data_proyek/` (2 juta baris, ±200 MB) bisa ditambahkan ke `.gitignore` karena tidak untuk di-upload?
- **Keputusan:** Ya, sangat disarankan. Ditambahkan `proyek-akhir/data_proyek/` ke `.gitignore`.

## [2026-11-30 23:56 WIB] — Troubleshooting #1: `start-dfs.sh` Gagal (`ssh: connect to host localhost port 22: Connection refused`)
- **Masalah:** `start-dfs.sh` gagal menyalakan NameNode/DataNode karena koneksi SSH ke `localhost:22` ditolak, sehingga `hdfs dfsadmin -report` error `Connection refused` ke `localhost:9000`.
- **Penyebab:** Layanan `sshd` (OpenSSH daemon) belum aktif di Arch Linux.
- **Solusi:** Jalankan `sudo systemctl start sshd` terlebih dahulu, baru ulangi `start-dfs.sh` dan cek `jps`.

## [2026-11-30 23:58 WIB] — Pembaruan `startup.md`
- **Catatan:** Menambahkan `sudo systemctl start sshd` ke bagian startup HDFS di `startup.md` agar tidak terlewat di sesi berikutnya.

## [2026-12-01 00:07 WIB] — Masuk Tahap 1: Ingesti HDFS
- **Pertanyaan:** Cara `mkdir` & `put` di HDFS, validasi alasan pemisahan `raw` vs `curated`, serta asal & arti `replication = 1`.
- **Catatan:** Pemahaman user tentang `raw` sebagai checkpoint/immutable & `curated` sebagai sumber olahan sudah tepat. `replication = 1` berasal dari `hdfs-site.xml` (`dfs.replication=1`) karena mode *pseudo-distributed* (1 DataNode), berbeda dengan klaster nyata yang umumnya memakai `replication = 3`.

## [2026-12-01 06:19 WIB] — Milestone Tahap 1 Selesai
- **Status:** Struktur HDFS `/user/kaky/tidarmart/...` sudah dibuat, data terunggah, dan bukti `hdfs dfs -du -h` + `hdfs fsck` sudah dicek.
- **Langkah Berikutnya:** Masuk ke **Tahap 2 (Profiling Veracity & Variety)** menggunakan `StructType` eksplisit.
