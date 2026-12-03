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

## [2026-12-01 06:23 WIB] — Pertanyaan Tahap 2: Cara Pengerjaan & Bagian yang Di-screenshot
- **Pertanyaan:** Bagaimana cara mengerjakan Tahap 2 dan bagian mana yang harus di-screenshot?
- **Jawaban:** Gunakan `StructType` eksplisit saat membaca dari HDFS, hitung metrik veracity (total baris, `order_id` unik, `% null`, harga negatif, `approxQuantile` + IQR `qty`, variasi `kota`) ke 1 tabel ringkasan "Sebelum Pembersihan", lalu profil variasi atribut & `tags` `produk.json`. Screenshot: (1) Tabel ringkasan "Sebelum Pembersihan", (2) Tabel variasi atribut `produk.json` per kategori.

## [2026-12-01 06:26 WIB] — Contoh Struktur Cell & Ekspektasi Output Tahap 2
- **Pertanyaan:** Bagaimana bentuk cell Tahap 2 dan ekspektasi outputnya?
- **Jawaban:** Memberikan contoh struktur cell PySpark (`StructType`, profiling veracity, kuantil + IQR, variasi atribut `produk.json`) beserta perkiraan outputnya untuk referensi pengerjaan mandiri.

## [2026-12-01 06:30 WIB] — Klarifikasi Cell 2 Tahap 2
- **Pertanyaan:** Mengapa `ringkasan_sebelum` ditulis ulang di baris akhir cell, dan apakah tabel ringkasan itu sejak IQR?
- **Jawaban:** Menulis `ringkasan_sebelum` di baris terakhir cell Jupyter bertujuan agar DataFrame Pandas dirender sebagai tabel HTML rapi (karena assignment `=` tidak mencetak output). Tabel ringkasan tersebut merangkum seluruh metrik *veracity* dari awal (total baris, duplikat, null, harga negatif, outlier IQR, hingga variasi kota), bukan hanya dari IQR.

## [2026-12-01 06:32 WIB] — Konfirmasi Output yang Di-screenshot di Tahap 2
- **Pertanyaan:** Output kode mana saja yang perlu di-screenshot di Tahap 2?
- **Jawaban:** (1) Output Cell 2: Tabel `ringkasan_sebelum` (bukti *Veracity*), dan (2) Output Cell 3: Tabel persentase atribut `produk.json` per kategori + Top Tags (bukti *Variety*). Cell 1 tidak perlu di-screenshot.

## [2026-12-01 06:42 WIB] — Verifikasi Output Tahap 2 (`produk.json` Variety)
- **Pertanyaan:** Apakah wajar jika di tabel atribut `produk.json` ada yang `0.0` dan `100.0` (rata kiri)?
- **Jawaban:** **Sangat wajar dan 100% benar.** Di `generator_data_proyek.py`, hanya 4 kategori (`Buku`, `Elektronik`, `Fashion`, `Makanan`) yang diberi atribut khusus (`100.0%`), sedangkan 4 kategori lainnya tidak punya atribut khusus (`0.0%`), dan `tags` muncul acak ~30% di semua kategori. Tampilan rata kiri adalah format standar `.show()` di PySpark.

## [2026-12-01 06:49 WIB] — Interpretasi Tahap 2 & Angka Aktual Dataset (`SEED 60070`)
- **Hasil Aktual Sebelum Pembersihan:**
  - Total Baris: `2,010,000` | Order ID Unik: `2,000,000` | Duplikat: `10,000` (`0.50%`)
  - Null `qty`: `5,993` (`0.30%`) | Null `harga_satuan`: `6,048` (`0.30%`)
  - Harga Negatif (`<= 0`): `2,081` (`0.10%`)
  - Outlier `qty (> 12.0)`: `1,063` (`0.053%`)
  - Variasi Kota: `24` variasi (seharusnya `8` kota)
- **Interpretasi User:** `StructType` dipilih agar tipe data 100% pasti (tidak menebak seperti `inferSchema` yang juga membaca data 2×), dan tabel membuktikan adanya 5 anomali *veracity* yang siap dibersihkan di Tahap 3.

## [2026-12-01 06:57 WIB] — Milestone Tahap 2 Selesai
- **Status:** Tahap 2 (Profiling *Veracity* & *Variety*) selesai dan terverifikasi.
- **Langkah Berikutnya:** Masuk ke **Tahap 3 (ETL & Parquet)** setelah istirahat sejenak.

## [2026-12-01 07:48 WIB] — Pertanyaan & Struktur Cell Tahap 3 (ETL & Parquet)
- **Pertanyaan:** Cara kerja `dropDuplicates`, urutan buang `NaN` vs duplikat, pengertian IQR & outlier `999`, tabel sebelum vs sesudah, serta struktur cell Tahap 3.
- **Jawaban:** `dropDuplicates(["order_id"])` menyisakan 1 baris per `order_id` (urutan terbaik: filter `NaN`/negatif/outlier dulu baru `dropDuplicates`). IQR adalah rentang tengah (`Q3 - Q1`) untuk mendeteksi outlier ekstrem (`> 12.0`, yaitu `999`). Tabel Tahap 3 menggabungkan `ringkasan_sebelum` dan `ringkasan_sesudah` berdampingan.

## [2026-12-01 07:50 WIB] — Klarifikasi Logika `Null qty = 0` Sesudah Pembersihan
- **Pertanyaan:** Mengapa di tabel sesudah pembersihan `Null qty` menjadi `0`? Apakah diisi dari histori atau karena dibuang?
- **Jawaban:** Menjadi `0` **karena baris yang `qty`-nya null sudah dibuang** (bukan diisi dari histori). Total baris ikut berkurang sekitar ~0,75% (~15 ribu baris rusak) + ~0,5% duplikat, sehingga sisa data bersih ~1,985 juta baris 100% valid tanpa angka tebakan.

## [2026-12-01 07:52 WIB] — Konfirmasi Urutan Pembersihan Tahap 3
- **Keputusan:** Urutan pembersihan dikunci: filter keluar `NaN` (`qty`/`harga_satuan`), harga negatif, dan outlier `qty` terlebih dahulu, baru `dropDuplicates(["order_id"])`.

## [2026-12-01 07:56 WIB] — Diskusi Ringan: Arch/CachyOS Native vs Ubuntu VM
- **Pertanyaan:** Apakah menjalankan Big Data di Arch Linux lebih ringan daripada Ubuntu?
- **Jawaban:** Ya, terutama karena berjalan **native (bare-metal)** tanpa overhead VirtualBox VM serta minim background daemon (seperti `snapd`), sehingga RAM & CPU lebih lega untuk JVM Spark dan Hadoop.

## [2026-12-01 07:57 WIB] — Catatan Perbandingan Arch/CachyOS Native vs Ubuntu VM
- **Permintaan:** Membuat ringkasan perkiraan perbandingan kecepatan Arch Linux (`uv`) vs Ubuntu VirtualBox (`conda`).
- **Tindakan:** Dibuat [perbandingan_arch_vs_ubuntu_vm.md](file:///mnt/alterra/repos/praktikum-big-data/proyek-akhir/perbandingan_arch_vs_ubuntu_vm.md) (estimasi teknis ~20–35% lebih responsif secara keseluruhan karena *bare-metal* I/O & minim overhead VM).

## [2026-12-01 08:04 WIB] — Pembaruan Perbandingan: `pacman` & Eksplorasi Arch Linux
- **Catatan:** Menambahkan poin kemudahan instalasi (`pacman` + AUR vs `apt`/`snap`) dan transparansi eksplorasi sistem (`systemd`, Arch Wiki) ke `perbandingan_arch_vs_ubuntu_vm.md`.

## [2026-12-01 08:12 WIB] — Rekap Justifikasi Tahap 3 & Benchmark CSV vs Parquet
- **Benchmark User (CSV vs Parquet):** Waktu eksekusi 3× uji: `[5:3, 8:2, 5:2]` detik (Parquet konsisten **~2–4× lebih cepat** dari CSV).
- **Rekap Justifikasi:**
  - Pembersihan: buang `NaN` (<0,6%) & harga negatif (0,1%) agar tidak mengarang harga; buang outlier `qty > 12.0` (0,053%) berdasar IQR; `dropDuplicates(["order_id"])`; `initcap(trim(kota))`.
  - Partisi `bulan`: 6 partisi rapi, mempercepat *partition pruning* tren waktu, menghindari *small files*.

## [2026-12-01 08:23 WIB] — Penjelasan Konsep: Outlier `qty` & `initcap()`
- **Pertanyaan:** Apa itu outlier `qty` dan apa fungsi `initcap`?
- **Jawaban:** Outlier `qty` adalah nilai ekstrem/nyeleneh (`qty = 999`) yang jauh di luar kebiasaan normal pembelian (`1–7`). `initcap()` mengubah huruf pertama setiap kata menjadi kapital (`"SEMARANG"` / `"semarang"` -> `"Semarang"`).

## [2026-12-01 08:31 WIB] — Penjelasan `partitionBy("bulan")` (Sebelum vs Sesudah)
- **Pertanyaan:** Bagaimana kondisi sebelumnya tanpa partisi, solusi `partitionBy("bulan")`, dan efeknya?
- **Jawaban:** Sebelumnya semua ~1,98 juta baris tercampur sehingga query bulan tertentu harus membaca seluruh data. Dengan `partitionBy("bulan")`, HDFS membagi ke 6 folder (`2026-01` s/d `2026-06`), sehingga query waktu hanya membaca folder terkait (*partition pruning*) dan jumlah file tetap rapi.

## [2026-12-01 08:35 WIB] — Milestone Tahap 3 Selesai
- **Status:** Tahap 3 (ETL, Parquet `partitionBy("bulan")`, komparasi CSV vs Parquet, tabel Sebelum vs Sesudah) selesai dan dipersiapkan untuk `git push`.
- **Langkah Berikutnya:** Masuk ke **Tahap 4 (Analitik Batch A–E & Varian 0: F, G, H)**.

## [2026-12-01 08:45 WIB] — Diskusi Tahap 4: Struktur Cell, Screenshot, & Ekspektasi Output
- **Pertanyaan:** Bagaimana struktur cell Tahap 4 (A–E dan Varian 0: F–H), bagian mana yang di-screenshot, dan ekspektasi outputnya?
- **Jawaban:** Memberikan kerangka 2 cell utama (4A–4E dan 4F–4H), dengan `F.broadcast()` untuk join, Window `lag`/`dense_rank`/`rowsBetween`, Spark SQL + `explain()`, serta grafik bucket `jarak_km` (PNG) untuk 4G.

## [2026-12-01 08:51 WIB] — Verifikasi Output Tahap 4A–4E
- **Status:** Seluruh output 4A–4E **100% valid**.
- **Bukti Kunci:**
  - `4B`: Tren bulanan 2026-01 s/d 2026-06 (Februari turun `-9.47%` karena jumlah hari lebih sedikit, Maret rebound `+10.43%`).
  - `4E`: `Selisih baris DataFrame vs SQL: 0` dengan *Physical Plan* identik (`BroadcastHashJoin` + `WindowGroupLimit` + `Window`).

## [2026-12-01 08:53 WIB] — Penjelasan Tampilan `Physical Plan` (`explain()`)
- **Pertanyaan:** Apakah `Physical Plan` memang ditampilkan dan bentuknya miring berjenjang?
- **Jawaban:** Ya, wajib ditampilkan sesuai instruksi Tahap 4E (`explain()`). Bentuk berjenjang (*tree*) adalah format standar Spark: eksekusi dimulai dari paling bawah/dalam (`FileScan` & `BroadcastExchange`) naik ke `BroadcastHashJoin`, `HashAggregate`, `Window`, dan `Filter`.

## [2026-12-01 08:55 WIB] — Klarifikasi Screenshot Wajib di PDF
- **Pertanyaan:** Apakah ada screenshot wajib dari tahap sebelumnya yang terlewat dari PDF?
- **Jawaban:** Tidak ada yang terlewat. Di PDF, satu-satunya **screenshot wajib** hanyalah **Spark UI (`port 4040`) di Tahap 8**, plus **grafik 4G** dan **diagram arsitektur**. Untuk Tahap 1–4 (`hdfs fsck`, tabel veracity, CSV vs Parquet, `explain()`), PDF meminta **bukti/tabel hasil** di Laporan & Slide (boleh berupa teks/tabel yang disalin, atau screenshot bila ingin praktis).

## [2026-12-01 10:00 WIB] — Contoh Kalimat Interpretasi Bisnis Tahap 4A–4E
- **Pertanyaan:** Apa maksud "1 kalimat interpretasi bisnis per analisis" dan apa yang dikomentari?
- **Jawaban:** Menjelaskan makna bisnis/tindakan dari angka tabel (bukan sekadar membaca ulang angka), misalnya prioritas stok kategori terlaris (4A), pola musiman bulanan (4B), penyesuaian promo per kota (4C), pemantauan tren halus via MA-7 (4D), dan fleksibilitas SQL vs DataFrame dengan performa identik (4E).

## [2026-12-01 15:02 WIB] — Pemahaman Tahap 4E (*Catalyst Optimizer* & *Equivalence Testing*)
- **Catatan:** Paham bahwa uji `exceptAll(...).count() == 0` adalah standar *equivalence testing*, dan bahwa Spark SQL maupun PySpark DataFrame API sama-sama dikompilasi oleh *Catalyst Optimizer*, sehingga tim analitik bebas memilih SQL atau PySpark tanpa takut beda hasil maupun performa.

## [2026-12-01 15:20 WIB] — Hasil & Interpretasi Varian 0 (`4F–4H`)
- **Temuan Aktual:**
  - `4F`: COD paling sering dibatalkan (`27,18%` vs ~`17,8–17,9%` metode lain); kombinasi tertinggi **Kebumen + COD (`29,34%`)**.
  - `4G`: Grafik `grafik_4g_pembatalan_jarak.png` tersimpan; pembatalan naik seiring jarak pengiriman.
  - `4H`: Top 3 kota paling merugi: **Kebumen (`Rp 63,95 M`, 53.693 batal)**, **Yogyakarta (`Rp 61,63 M`, 52.510 batal)**, **Solo (`Rp 60,86 M`, 51.112 batal)**.
- **Catatan:** `E10` = $\times 10^{10}$ (puluhan miliar rupiah), dan ~50.000 batal/kota wajar karena ~20% dari ~250.000 transaksi/kota.

## [2026-12-01 21:53 WIB] — Penjelasan Istilah Bisnis 4H: SLA Logistik & Mitigasi COD
- **Pertanyaan:** Apa maksud perbaikan SLA logistik dan mitigasi COD pada interpretasi 4H?
- **Jawaban:** **Perbaikan SLA logistik** berarti mempercepat/menjamin batas waktu pengiriman (misal lewat hub regional atau kurir lebih cepat) agar `lama_kirim_hari` turun. **Mitigasi COD** berarti mengurangi risiko batal pada bayar di tempat (misal verifikasi konfirmasi/OTP, batas maksimal nominal COD, atau syarat riwayat pelanggan baik).

## [2026-12-01 22:01 WIB] — Milestone Tahap 4 Selesai -> Masuk Tahap 5 (MongoDB)
- **Status:** Tahap 4 (Analitik Batch A–E & Varian 0: F–H) selesai.
- **Langkah Berikutnya:** Nyalakan `sudo systemctl start mongodb` (Non-AVX), lalu kerjakan Tahap 5.

## [2026-12-01 22:24 WIB] — Penjelasan Perbedaan MongoDB AVX vs Non-AVX
- **Pertanyaan:** Apa perbedaan MongoDB Non-AVX dan AVX?
- **Jawaban:** MongoDB AVX memakai set instruksi CPU modern (AVX) dan langsung *crash* (`Illegal instruction`) jika CPU tidak mendukungnya. MongoDB Non-AVX (`v4.4.29`) dikompilasi tanpa instruksi AVX agar kompatibel dengan CPU non-AVX, dengan fitur query, indeks, dan PyMongo yang sama persis.

## [2026-12-01 22:31 WIB] — Struktur Cell Tahap 5 (MongoDB)
- **Status:** `mongosh` ping berhasil (`ok: 1`).
- **Rencana Cell:** (1) Muat `pelanggan.json` & `produk.json` via `json.loads` (tipe native Python), (2) Hitung Profil Pelanggan 360 di Spark + simpan batch 5.000 via `toLocalIterator()`, (3) Uji indeks `pelanggan_id` (`COLLSCAN` vs `IXSCAN`) + 5 operasi MongoDB.

## [2026-12-01 22:45 WIB] — Pertanyaan: Replikasi di MongoDB vs HDFS
- **Pertanyaan:** Apakah MongoDB juga memiliki replikasi (salinan) seperti HDFS?
- **Jawaban:** Ya, di MongoDB disebut **Replica Set** (1 *Primary* + beberapa *Secondary* untuk *high availability*). Di laptop kita saat ini berjalan mode **Standalone** (1 node tunggal, mirip HDFS `replication = 1`).

## [2026-12-01 22:50 WIB] — Pertajam Interpretasi Tahap 5 (NoSQL vs Parquet/HDFS & Indexing)
- **Pertanyaan:** Bagaimana menyusun argumen yang kuat untuk kecocokan `produk` di MongoDB, hasil indeks, dan 2 skenario Parquet/HDFS vs MongoDB?
- **Jawaban:**
  1. `produk` cocok di MongoDB karena **skema bervariasi per kategori** (`garansi_bulan`, `ukuran`, `penerbit`, `tags` array) tanpa membuang kolom `NULL` seperti di SQL.
  2. Indeks mengubah `COLLSCAN` (scan 50k dokumen) menjadi `IXSCAN` (lompat langsung via B-Tree).
  3. **Parquet/HDFS** untuk analitik batch jutaan baris (OLAP/ML); **MongoDB** untuk *lookup* cepat 1–beberapa dokumen & katalog fleksibel di aplikasi/API (OLTP).

## [2026-12-01 22:54 WIB] — Pemahaman Trade-off Indeks MongoDB
- **Insight User:** Indeks mempercepat pembacaan (seperti rangkuman/daftar isi), namun membuat operasi tulis lebih berat karena harus memperbarui indeks juga.
- **Konfirmasi:** Tepat sekali! Indeks B-Tree mempercepat `find()` (`IXSCAN`), sedangkan saat `insert`/`update` memang ada sedikit overhead memperbarui indeks—itulah mengapa indeks dibuat *setelah* proses *bulk insert* 50.000 dokumen selesai.

## [2026-12-01 22:58 WIB] — Analogi Cara Kerja Indeks B-Tree (`COLLSCAN` vs `IXSCAN`)
- **Pertanyaan:** Bagaimana alur "melompat" pada indeks sehingga *scope* pencarian jauh lebih sedikit?
- **Jawaban:** Indeks B-Tree menyimpan nilai `pelanggan_id` secara **terurut** beserta alamat dokumennya. Saat mencari `12345`, MongoDB membelah rentang pencarian (seperti *binary search* / kamus) sehingga hanya butuh ~3–4 lompatan untuk menemukan alamat dokumen, bukan memeriksa 50.000 dokumen satu per satu.

## [2026-12-01 23:00 WIB] — Analogi Indeks vs `object`/`dict`
- **Pertanyaan:** Apakah indeks bekerja seperti `object`/`dict` yang langsung menuju nilainya?
- **Jawaban:** Ya, mirip dengan `dict`/`object` (tidak perlu looping semua data). Bedanya, `dict` memakai *Hash Table* di RAM, sedangkan indeks database memakai **B-Tree** di disk agar selain mencari nilai persis (`=`), juga bisa mencari rentang (`$gt`, `$lt`) dan mengurutkan (`$sort`).

## [2026-12-01 23:02 WIB] — Penyempurnaan Kalimat Interpretasi Tahap 5
- **Permintaan:** Merapikan kalimat interpretasi Tahap 5 (kecocokan `produk.json` di MongoDB, hasil uji indeks, dan 2 skenario Parquet/HDFS vs MongoDB).
- **Status:** Disusun versi rapi untuk langsung dipakai di sel Markdown Tahap 5.

## [2026-12-02 06:38 WIB] — Masuk Tahap 6: Brainstorming Cell Structured Streaming
- **Status:** MongoDB sudah dimatikan. Masuk Tahap 6.
- **Rencana Cell:** Dibagi menjadi **3 cell**: (1) Hitung P99.9 + `readStream` + start 2 query (`complete+memory` & `append+parquet`), (2) Copy `stream_01..10.csv` + `processAllAvailable()` ("Hasil Sebelum"), (3) Copy `stream_11..20.csv` + `processAllAvailable()` ("Hasil Sesudah") + `query.stop()`.

## [2026-12-02 06:48 WIB] — Milestone Tahap 6 Selesai & Interpretasi Streaming
- **Bukti Aktual:**
  - Sebelum (`stream_01..10`): Solo (06:00–07:00) `242` pesanan (`Rp 2,07 M`), Anomali `26`.
  - Sesudah (`stream_11..20`): Solo (06:00–07:00) naik ke `536` pesanan (`Rp 2,42 M`), Anomali naik ke `48`.
  - `Streaming aktif tersisa: 0`.
- **Interpretasi:** Sumber lokal (`stream_staging/`) dipilih untuk kecepatan & kestabilan simulasi live demo (dibanding latensi `hdfs dfs -put`); `complete` + `memory` dipakai untuk agregasi window (pola Pertemuan 10) agar bisa di-query `spark.sql()`, sedangkan `append` + `parquet` untuk filter anomali *stateless*.

## [2026-12-02 07:01 WIB] — Masuk Tahap 7: Machine Learning dengan MLlib
- **Rencana Cell:** 3 cell utama: (1) Model 1 Klasifikasi Pembatalan (`LR` vs `RF` dgn `weightCol`), (2) Model 2 Regresi `lama_kirim_hari` (`LR` vs `RFRegressor`), (3) Eksperimen peningkatan + simpan & verifikasi `PipelineModel.load()` dari HDFS.

## [2026-12-02 07:03 WIB] — Pertanyaan: Apakah Folder `stream_anomali_out` Perlu Di-upload?
- **Pertanyaan:** Apakah `stream_anomali_out` / folder output streaming perlu di-upload?
- **Jawaban:** **Tidak perlu** di-upload ke Google Drive maupun di-commit ke Git. Yang dikumpulkan hanya 5 berkas luaran PDF Bagian 9 (`Proyek.ipynb`, `Laporan.pdf`, `Slide.pdf`, `Demo.mp4`, `Info.txt`) + `generator_data_proyek.py`.

## [2026-12-02 07:03 WIB] — Menghapus Folder Output Streaming dari GitHub & Menambah ke `.gitignore`
- **Tindakan:** Menambahkan `stream_staging/`, `stream_anomali_out/`, `stream_anomali_chk/`, `stream_risk_out/`, `stream_risk_chk/` ke `.gitignore`.

## [2026-12-02 07:04 WIB] — Penjelasan Istilah Git: `chore`
- **Pertanyaan:** Apa arti `chore` pada pesan commit?
- **Jawaban:** Dalam standar *Conventional Commits*, `chore:` menandakan pekerjaan pemeliharaan/kebersihan repositori (misal atur `.gitignore`, hapus file sementara), bukan fitur baru (`feat:`) atau perbaikan bug (`fix:`).

## [2026-12-02 07:07 WIB] — Pemetaan `# TODO` Tahap 7 ke 3 Cell
- **Pertanyaan:** Bagaimana hubungan alur `# TODO` di notebook dengan 3 cell Tahap 7?
- **Jawaban:** `# TODO` di notebook adalah ringkasan 4 poinnya, sedangkan 3 cell adalah implementasi detailnya: `# TODO 1` -> Cell 1, `# TODO 2` -> Cell 2, dan `# TODO 3 & 4` -> Cell 3.

## [2026-12-02 07:08 WIB] — Penandaan Komentar `# 1–4` pada Cell Tahap 7
- **Permintaan:** Menandai setiap cell Tahap 7 sesuai komentar `# 1` s/d `# 4`.
- **Status:** Diberikan label komentar per cell.

## [2026-12-02 07:25 WIB] — Peringatan Java 11 `SizeEstimator$` (Harmless Warning)
- **Pertanyaan:** Apa arti `WARNING: Illegal reflective access by org.apache.spark.util.SizeEstimator$`?
- **Jawaban:** Peringatan bawaan Java 11 + Spark 3.5 saat Spark menaksir ukuran objek di memori. **Bukan error** dan aman diabaikan.

## [2026-12-02 07:43 WIB] — Milestone Tahap 7 Selesai & Hasil Aktual MLlib
- **Model 1 (Klasifikasi Pembatalan):**
  - `LogisticRegression`: AUC `0.6113`, Accuracy `0.6000`, F1 `0.6381` (terbaik).
  - `RandomForest (30, d=6)`: AUC `0.6079`, Accuracy `0.5757`, F1 `0.6173`.
  - Eksperimen `RF (50, d=8 + FE)`: AUC naik ke `0.6084`, F1 naik ke `0.6262`.
  - Verifikasi `PipelineModel.load()`: Selisih `0`.
- **Model 2 (Regresi `lama_kirim_hari`):**
  - `LinearRegression`: RMSE `0.6656` hari, R² `0.7346` (terbaik).
  - `RFRegressor (30, d=6)`: RMSE `0.7097` hari, R² `0.6982`.

## [2026-12-02 08:23 WIB] — Ringkasan Diskusi Mendalam (`/btw`): Mengapa *Accuracy* Menyesatkan & Cara Kerja `weightCol`
- **Jumlah Interaksi:** 15× request & respon dalam sesi tanya-jawab terfokus.
- **Alur Perjalanan Pemahaman (Bertahap dari Awal hingga Paham):**
  1. **Kebingungan Awal (Istilah "Model Malas" & *Accuracy* 80%):**  
     User sempat bingung maksud *"model malas menebak Selesai"* dan bagaimana *Accuracy* bisa 80% padahal gagal total: *"model malas itu apa, dan kenapa menebak selesai?"* serta *"kenapa dia bilang akurasinya terlihat tinggi 80%, padahal dia gagal total mendeteksi pesanan?"* — hingga akhirnya paham lewat analogi ujian 100 soal (80 `A`, 20 `B`) bahwa menjawab `A` semua adalah strategi matematika untuk memperkecil jumlah salah.
  2. **Kesalahpahaman Peran Model 1 vs Model 2:**  
     User sempat mengira Model 2 yang memakai `weightCol` dan menyesatkan: *"kayaknya keduanya sama, bedanya yang model 2 pakai weightcol"* dan *"jadi yang menyesatkan itu model 2?"* — lalu terklarifikasi bahwa **Model 1** (Klasifikasi Pembatalan) yang memakai `weightCol` dan *Accuracy*-nya menyesatkan, sedangkan **Model 2** (Regresi `lama_kirim_hari`) memprediksi angka hari pengiriman (diukur dengan RMSE & R²).
  3. **Proses Belajar Iteratif & "Cheatsheet" Kunci Jawaban:**  
     User mempertanyakan bagaimana model tahu dirinya salah di tiap iterasi (`1..20`) dan membelokkan jawabannya: *"kok dia tau kalo dia salah, dia lihat cheatsheet nya atau bagaimana, siapa yang memberi tahu dia salah?"* — lalu terjawab bahwa kolom `flag_batal` di data latih bertindak sebagai kunci jawaban selama `.fit()`, dan *gradient* mengarahkan pembaruan bobot (pada `LogisticRegression`) atau cabang `if-else` pohon keputusan (pada `RandomForest` dengan `numTrees` & `maxDepth`).
  4. **Titik Balik & Intuisi Utama User:**  
     User merumuskan sendiri intuisi yang sangat tajam: *"Model tidak se-effort belajar kelas Batal karena jumlah Selesai jauh lebih banyak."* Lalu memahami bahwa hukuman `weightCol="classWeight"` (`~2.5` untuk Batal, `~0.6` untuk Selesai) dipasang eksplisit di data latih agar kedua kelas mendapat prioritas seimbang (50:50) di setiap iterasi.

## [2026-12-02 11:09 WIB] — Klarifikasi Perbandingan Model 1 & Model 2
- **Pertanyaan:** Apakah Model 1 dan Model 2 berbeda tujuan, dan masing-masing membandingkan 2 algoritma?
- **Jawaban:** **Betul!** Model 1 (Klasifikasi batal) membandingkan `LogisticRegression` vs `RandomForestClassifier`, sedangkan Model 2 (Regresi `lama_kirim_hari`) membandingkan `LinearRegression` vs `RandomForestRegressor`.

## [2026-12-02 11:13 WIB] — Penyempurnaan Bahasa Sendiri: Perbandingan Model Tahap 7
- **Catatan:** User menjelaskan perbandingan Model 1 & Model 2 dengan bahasa sendiri yang intuitif (`LogisticRegression` = satu rumus, `RandomForest` = `if-else` bercabang).

## [2026-12-02 11:18 WIB] — Penjelasan Intuitif `LinearRegression` vs `RandomForestRegressor`
- **Pertanyaan:** Apa perbedaan cara kerja `LinearRegression` vs `RandomForestRegressor`?
- **Jawaban:** `LinearRegression` membuat **satu rumus garis lurus** yang langsung menghasilkan angka hari, sedangkan `RandomForestRegressor` memakai **kumpulan pohon `if-else` bercabang** lalu merata-ratakan tebakan angkanya.

## [2026-12-02 11:25 WIB] — Klarifikasi `RandomForest` (Classifier vs Regressor) & `Logistic` vs `Linear`
- **Pertanyaan:** Perbedaan `RandomForestClassifier` vs `RandomForestRegressor`, serta `LogisticRegression` vs `LinearRegression`.
- **Jawaban:** Kedua `RandomForest` sama-sama membuat **kumpulan banyak pohon** (`numTrees`), bedanya `Classifier` menebak kategori (voting) dan `Regressor` menebak angka (rata-rata). `LinearRegression` menghasilkan angka bebas, sedangkan `LogisticRegression` membungkusnya dengan fungsi Sigmoid agar hasilnya berupa probabilitas `0–1`.

## [2026-12-02 11:27 WIB] — Klarifikasi Nama `RandomForestClassifier`
- **Catatan:** Nama kelas asli di Model 1 adalah `RandomForestClassifier`, hanya disingkat labelnya menjadi `"RandomForest (30, d=6)"` di tabel evaluasi.

## [2026-12-02 11:35 WIB] — Finalisasi Catatan Perbandingan Model Tahap 7
- **Tindakan:** Melengkapi kalimat perbandingan Model 1 & Model 2 beserta catatan `RandomForestClassifier` vs `RandomForestRegressor` dan `LogisticRegression` vs `LinearRegression`.

## [2026-12-02 12:28 WIB] — Klarifikasi "Angka Bebas" pada `LinearRegression`
- **Pertanyaan:** Apa maksud "angka bebas" pada `LinearRegression`?
- **Jawaban:** Angka kontinu yang tidak dibatasi hanya `0–1` (bisa `1.5`, `3.2`, `10.8`, dst.), berbeda dengan `LogisticRegression` yang mengunci outputnya di rentang `0.0–1.0` (probabilitas).

## [2026-12-02 12:55 WIB] — Diskusi: Relevansi Model 2 vs Memaksakan Model 3
- **Pertanyaan:** Mengapa Model 2 lebih relevan, dan bagaimana jika memaksakan Model 3?
- **Jawaban:** Model 2 (`lama_kirim_hari`) menyatu langsung dengan **VARIAN 0 (Pembatalan & Logistik)**. Jika memakai Model 3 (K-Means RFM), tetap sah secara aturan (2 dari 3 model), tetapi alur cerita bisnisnya jadi kurang fokus karena K-Means RFM lebih cocok untuk Varian 1 (nilai pelanggan).

## [2026-12-02 13:00 WIB] — Penjelasan Singkat Fitur RFM
- **Pertanyaan:** Apa isi fitur RFM pelanggan?
- **Jawaban:** **R (Recency)** = jarak hari sejak transaksi terakhir, **F (Frequency)** = jumlah total transaksi, **M (Monetary)** = total nilai belanja.

## [2026-12-02 13:03 WIB] — Milestone Tahap 7 Selesai -> Masuk Tahap 8 (Integrasi & Optimasi)
- **Status:** Tahap 7 (MLlib Model 1 & Model 2 + simpan/load HDFS) selesai.
- **Rencana Tahap 8:** (1) Integrasi `PipelineModel` Model 1 ke data stream + filter `risiko_batal >= 0.5`, (2) Studi sumber daya `shuffle.partitions = 4 vs 200` + screenshot Spark UI `http://localhost:4040` **sebelum `spark.stop()`**.

## [2026-12-02 23:06 WIB] — Troubleshooting: `WARN HttpParser: Header is too large 8193>8192`
- **Masalah:** Muncul `WARN HttpParser: Header is too large 8193>8192` saat mengakses Spark UI (`localhost:4040`).
- **Penyebab:** Cookie `localhost` di browser (dari JupyterLab/aplikasi lokal lain) melebihi batas header 8 KB Jetty Spark UI.
- **Solusi:** Buka `http://127.0.0.1:4040` atau gunakan **Incognito/Private Window** jika halaman gagal dimuat.

## [2026-12-02 23:09 WIB] — Verifikasi Screenshot Spark UI (`127.0.0.1:4040/stages/`)
- **Status:** Screenshot tab `Stages` Spark UI (`TidarMart application UI`) sudah valid dan sangat jelas menampilkan `Duration`, `Tasks: Succeeded/Total` (`1/1`, `2/2`), `Input` (`14.1 MiB`), serta `Shuffle Read`/`Shuffle Write` (`37.4 KiB`).
- **Langkah Berikutnya:** Jalankan `spark.stop()`, lengkapi Markdown penutup Tahap 8, lalu susun Laporan PDF, Slide, dan Video Demo.

## [2026-12-02 23:10 WIB] — Klarifikasi Keberhasilan Screenshot Spark UI
- **Catatan:** Sebelumnya sempat muncul warning cookie `localhost` (`8193>8192`), namun setelah diakses via `127.0.0.1:4040/stages/`, seluruh metrik Stages/Tasks tampil lengkap tanpa kendala.

## [2026-12-02 23:14 WIB] — Persiapan Rekaman Video Demo (`2505060070_Sholahuddin Ahmad_Demo.mp4`)
- **Pertanyaan:** Bagaimana cara merekam video demo 3–5 menit dan mulai dari mana?
- **Jawaban:** Disusun alur rekaman 3–5 menit: (1) Intro & cek HDFS (`jps`, `hdfs dfs -du -h`), (2) Tunjukkan notebook Tahap 1–5 sekilas, (3) Demo **live Tahap 6 (Streaming)** sebelum vs sesudah, (4) Demo **live Tahap 7–8 (`PipelineModel.load()` + skoring risiko stream)**, (5) Penutup `spark.stop()`.

## [2026-12-02 23:20 WIB] — Checklist Reset & Urutan Service Sebelum Rekam Video Demo
- **Pertanyaan:** Apa yang harus dihapus untuk reset dari awal sebelum rekam video demo, dan bagaimana urutan `systemctl`/MongoDB?
- **Jawaban:** Tidak perlu menghapus `data_proyek/` atau HDFS. Folder streaming lokal (`stream_staging`, `stream_anomali_*`, `stream_risk_*`) sudah otomatis dibersihkan oleh `shutil.rmtree()` di kode. Cukup pastikan `sshd` & `start-dfs.sh` aktif sebelum rekam; `mongodb.service` tidak perlu dinyalakan jika video fokus ke demo live Tahap 6 & Tahap 8.

## [2026-12-02 23:22 WIB] — Ringkasan Isi Wajib Video Demo (3–5 Menit)
- **Pertanyaan:** Apa saja yang direkam di video demo?
- **Jawaban:** (1) Cek HDFS (`jps`, `hdfs dfs -du -h`), (2) Scroll cepat hasil Tahap 1–5, (3) **Live run Tahap 6 (Streaming)** sebelum vs sesudah, (4) **Live run Tahap 8 (`PipelineModel.load` + skoring stream)** + Spark UI `4040` + `spark.stop()`.

## [2026-12-02 23:26 WIB] — Alasan Video Demo Fokus ke 4 Bagian (3–5 Menit)
- **Pertanyaan:** Mengapa hanya 4 bagian (tidak me-run ulang semua Tahap 1–8 dari awal)?
- **Jawaban:** Sesuai PDF Bagian 9, video demo dibatasi **3–5 menit** sebagai cadangan demo langsung (*minimal streaming dan pemuatan model*). Jika me-run ulang seluruh Tahap 1–8 dari nol (HDFS upload + ETL 2 juta baris + training ML), durasinya akan jauh melebihi 5 menit.

## [2026-12-02 23:28 WIB] — Konfirmasi "Pipeline Berjalan" di Video Demo
- **Konfirmasi:** Ya, "menunjukkan pipeline berjalan" mencakup *scroll* alur Tahap 1–5 serta *live run* Tahap 6 (Streaming) dan Tahap 8 (pemuatan `PipelineModel` dari HDFS + skoring stream).

## [2026-12-02 23:31 WIB] — Briefing Narasi Video Demo (Tahap 6 & Tahap 8)
- **Permintaan:** Poin-poin penjelasan lisan untuk `stream_01..10`, `stream_11..20`, ambang `P99.9`, serta Tahap 8 saat merekam video demo.
- **Status:** Disusun skrip singkat poin per poin untuk narasi demo.

## [2026-12-02 23:55 WIB] — Klarifikasi Alur Query 1 vs Query 2 di Tahap 6
- **Pertanyaan:** Apakah tabel agregasi Query 1 membuang transaksi anomali P99.9, atau berjalan terpisah?
- **Jawaban:** Berjalan **paralel (terpisah)** dari sumber `df_stream` yang sama: Query 1 menghitung semua transaksi masuk per jam per kota, sedangkan Query 2 menyaring transaksi `> P99.9` ke sink terpisah sebagai peringatan dini (*alert*).

## [2026-12-02 23:56 WIB] — Penjelasan Mengapa `P99.9` = Top 0,1%
- **Pertanyaan:** Mengapa kita tahu anomalinya sekitar 0,1%?
- **Jawaban:** Dari definisi **Persentil 99,9 (`P99.9`)**: 99,9% transaksi berada di bawah ambang tersebut, sehingga sisanya (`100% - 99,9% = 0,1%`) otomatis merupakan transaksi dengan nilai paling ekstrem/mahal (sesuai contoh di PDF Tahap 6).

## [2026-12-02 23:57 WIB] — Alasan Memilih Ambang `P99.9`
- **Pertanyaan:** Mengapa kita memutuskan memakai `P99.9`?
- **Jawaban:** Pertama karena sesuai contoh di PDF Tahap 6; kedua secara bisnis agar sistem hanya memberi *alert* pada 0,1% transaksi paling ekstrem sehingga tidak membanjiri tim dengan *false alarm*.

## [2026-12-03 07:16 WIB] — Verifikasi Ulang Aturan Video Demo di PDF Bagian 9
- **Pertanyaan:** Apakah di PDF Bagian 9 yang direkam benar hanya Tahap 6 dan 8?
- **Jawaban:** PDF meminta video 3–5 menit *"menunjukkan pipeline berjalan, termasuk streaming dan pemuatan model"*. Artinya tetap perlihatkan alur Tahap 1–5 secara ringkas (*scroll* hasil & cek HDFS), lalu jalankan secara *live* Tahap 6 (Streaming) dan Tahap 8 (pemuatan model HDFS + skoring stream).

## [2026-12-03 07:17 WIB] — Penjelasan Istilah: Pipeline
- **Pertanyaan:** Apa arti *pipeline*?
- **Jawaban:** Alur kerja berurutan seperti jalur pipa/ban berjalan: output satu tahap otomatis menjadi input tahap berikutnya (HDFS `raw` -> ETL Parquet -> Analitik/MongoDB -> Streaming & MLlib).

## [2026-12-03 07:19 WIB] — Penyesuaian Alur Video Demo (Kondisi Sakit)
- **Pertanyaan:** Tidak bisa tampil di kamera OBS karena sakit; bagaimana alur video jika live Tahap 6, scroll Tahap 7, dan apa yang ditampilkan di Tahap 8?
- **Jawaban:** Tidak perlu webcam (PDF hanya meminta *screen recording*). Alur ringan: cek HDFS -> scroll Tahap 1–5 -> **live run Tahap 6** -> scroll Tahap 7 -> **live run Tahap 8 Cell 1 (`PipelineModel.load` + skoring stream)** -> tunjukkan Spark UI `4040` -> `spark.stop()`.

## [2026-12-03 07:22 WIB] — Klarifikasi Output `risiko_batal >= 0.5` vs Spark UI `4040`
- **Pertanyaan:** Bagaimana cara melihat `risiko_batal >= 0.5` di `localhost:4040/stages/`?
- **Jawaban:** `risiko_batal >= 0.5` dilihat di **output sel notebook** (`df_risk_res.show(10)`), bukan di Spark UI. Spark UI (`4040/stages/`) hanya menampilkan metrik eksekusi (stage, task, durasi, shuffle), bukan isi data.

## [2026-12-03 07:23 WIB] — Verifikasi Keamanan *Restart & Run All* dari Awal sampai Akhir
- **Pertanyaan:** Apakah perlu perintah hapus manual jika disuruh menjalankan dari awal sampai akhir, atau aman langsung *Run All*?
- **Jawaban:** **Aman langsung *Restart Kernel & Run All Cells*** tanpa hapus manual, karena seluruh cell sudah memakai `-p`/`-f`, `mode("overwrite")`, `delete_many({})`, dan `shutil.rmtree()`. Cukup pastikan `start-dfs.sh` (dan `mongodb.service` untuk Tahap 5) menyala.

## [2026-12-03 07:24 WIB] — Titik Mulai Rekaman Video Demo (Setelah `spark.stop()`)
- **Pertanyaan:** `spark` sudah di-stop, mulai rekaman dari mana?
- **Jawaban:** Jalankan dulu sel `spark_init` (dan baca `df_p` / `skema_transaksi`) **sebelum** menekan Record di OBS agar sesi Spark aktif. Setelah itu tekan Record → cek terminal (`jps`) → scroll Tahap 1–5 → *live run* Tahap 6 → scroll Tahap 7 → *live run* Tahap 8 Cell 1 → Spark UI `4040` → `spark.stop()`.

## [2026-12-03 07:26 WIB] — Lokasi `df_p = spark.read.parquet(...)`
- **Jawaban:** Ada di **Tahap 4 Cell 1** (`df_p = spark.read.parquet("hdfs://localhost:9000/user/kaky/tidarmart/curated/transaksi_parquet")`).

## [2026-12-03 07:28 WIB] — Konfirmasi Final Alur Rekaman Video Demo
- **Urutan:** Sebelum Record (`spark_init` + `skema_transaksi` + `df_p`) -> Saat Record (Terminal `jps` -> Scroll Tahap 1–5 -> Live Tahap 6 -> Scroll Tahap 7 -> Live Tahap 8 Cell 1 -> Spark UI `4040/stages/` -> `spark.stop()`).

## [2026-12-03 07:37 WIB] — Troubleshooting: `Cannot call methods on a stopped SparkContext`
- **Masalah:** Muncul `IllegalStateException: Cannot call methods on a stopped SparkContext` saat menjalankan `df_p = spark.read.parquet(...)`.
- **Penyebab:** `SparkSession` sebelumnya sudah di-stop (`spark.stop()`), dan sel `spark_init` belum dijalankan ulang.
- **Solusi:** **Restart Kernel** di JupyterLab lalu jalankan **Cell 1 (`spark_init`)** terlebih dahulu sebelum menjalankan sel Tahap 2 dan `df_p`.

## [2026-12-03 08:04 WIB] — Rekaman Video Demo Selesai (18 Menit -> Perlu Dipotong ke 3–5 Menit)
- **Status:** Rekaman video selesai (18 menit). Akan dipotong/concat menggunakan `ffmpeg` agar sesuai batas 3–5 menit di PDF Bagian 9.

## [2026-12-03 08:12 WIB] — Edit Video Demo (`ffmpeg`: Hapus Audio & Percepat Segmen 09:56–16:14)
- **Permintaan:** Menghapus suara latar belakang (`-an`), mempercepat segmen `09:56`–`16:14` (10×), dan menambahkan `obs-studio-output/` + `*.mp4` ke `.gitignore`.

## [2026-12-03 08:28 WIB] — Video Demo Hasil Edit Selesai
- **File:** `proyek-akhir/obs-studio-output/2026-12-03_07-45-32_edited.mp4` (`~48.5 MiB`, durasi `12:52`, tanpa audio, segmen `09:56–16:14` dipercepat 10×).
- **Langkah Berikutnya:** User melakukan finishing pemotongan akhir menjadi **3–5 menit** dengan nama `2505060070_Sholahuddin Ahmad_Demo.mp4`.

## [2026-12-03 08:36 WIB] — Panduan Adjust Speed di Video Editor (CapCut)
- **Pertanyaan:** Bagaimana cara mengatur kecepatan (*speed*) klip di editor video (CapCut)?
- **Jawaban:** Split klip di Timeline (`Ctrl+B` / ikon gunting) pada bagian awal & akhir yang ingin dipercepat, klik klip tersebut, lalu buka menu **Speed** (klik kanan klip → *Speed*, atau di panel kanan / ikon *Speed* di toolbar) dan atur ke `2x–5x` hingga total durasi 3–5 menit.

## [2026-12-03 08:37 WIB] — Catatan Editor Video: Tidak Ada Menu Speed
- **Temuan:** Editor video yang dipakai (OpenCut) belum memiliki fitur *Speed* di menu klik kanan/panel.
- **Solusi:** Gunakan `Ctrl+B` (*Split*) + `Delete` untuk membuang bagian jeda/loading agar pas 3–5 menit, atau percepat segmen tertentu lewat `ffmpeg`.

## [2026-12-03 08:39 WIB] — Finalisasi Video Demo: Percepat 3× (~4m17s) + Audio Cartoon On & On
- **Permintaan:** Mempercepat `2026-12-03_07-45-32_edited.mp4` menjadi 3–5 menit (~4m17s dengan 3× speed) dan menambahkan audio *Cartoon - On & On* dari `obs-studio-output/`, output ke `2505060070_Sholahuddin Ahmad_Demo.mp4`.

## [2026-12-03 08:45 WIB] — Video Demo Final Selesai!
- **File:** `proyek-akhir/2505060070_Sholahuddin Ahmad_Demo.mp4` (`~30.1 MiB`, durasi **`04:17`**, 1280×720 30fps, audio *Cartoon - On & On*).

## [2026-12-03 08:49 WIB] — Seluruh Luaran Final Selesai!
- **Luaran yang Dibuat:**
  1. `2505060070_Sholahuddin Ahmad_Info.txt` (`NPM`, `SEED=60070`, `VARIAN=0`, link repo)
  2. `2505060070_Sholahuddin Ahmad_Laporan.pdf` (8 halaman, gaya editorial Medium.com)
  3. `2505060070_Sholahuddin Ahmad_Slide.pdf` (10 slide 16:9)
- **Status Proyek:** Seluruh 5 berkas luaran (`Proyek.ipynb`, `Laporan.pdf`, `Slide.pdf`, `Demo.mp4`, `Info.txt`) lengkap dan siap di-upload ke Google Drive!

## [2026-12-03 09:17 WIB] — Feedback Desain Laporan & Slide (Opsi Kolaborasi)
- **Masukan User:** PDF saat ini masih terasa *AI slop* dan PDF tidak bisa diedit langsung; butuh format yang bisa di-update bersama sesuai arahan desain user.
- **Rekomendasi:** (1) Simpan source `laporan.html` & `slide.html` di `proyek-akhir/` agar bisa di-preview di browser, diedit bareng, dan di-render ulang ke PDF via `brave --headless`; atau (2) Edit visual di Google Docs/Slides/Canva/Figma lalu export PDF; atau (3) `.pptx` untuk Slide.

## [2026-12-03 09:18 WIB] — Memilih Opsi 1 (HTML + CSS di `proyek-akhir/draft/`)
- **Tindakan:** Menyalin `laporan.html` dan `slide.html` ke `proyek-akhir/draft/` agar user bisa preview di browser dan memberi arahan desain.

## [2026-12-03 09:28 WIB] — Arahan Desain Laporan (`laporan.html`): Banner, Font Outfit, & Folder `screenshots/`
- **Arahan User:** Tambahkan banner di bagian atas `laporan.html` (dengan border-radius), ganti font ke **Outfit**, serta periksa dan manfaatkan seluruh bukti gambar di `proyek-akhir/screenshots/`.

## [2026-12-03 09:30 WIB] — Update Laporan PDF (`banner-huddin.jpg`, Font Outfit, & Bukti Screenshots)
- **Tindakan:** Memperbarui `proyek-akhir/draft/laporan.html` dengan banner `banner-huddin.jpg` (`border-radius: 14px`), Google Font **Outfit**, dan seluruh tangkapan layar bukti nyata dari `proyek-akhir/screenshots/` (Tahap 1–8), lalu render ulang `2505060070_Sholahuddin Ahmad_Laporan.pdf` (**8 halaman**).

## [2026-12-03 09:33 WIB] — Ganti Kicker Atas Judul ke Tag Pill Ala Medium.com
- **Tindakan:** Menghapus teks kicker di atas judul `laporan.html` dan menggantinya dengan tag pill ala Medium.com (`Big Data`, `Apache Spark`, `Hadoop HDFS`, `MongoDB`, `Structured Streaming`), lalu render ulang PDF.

## [2026-12-03 09:34 WIB] — Penyesuaian Narasi Benchmark CSV vs Parquet (3× Pengulangan, 2–4× Lebih Cepat)
- **Tindakan:** Memperbarui kalimat benchmark CSV vs Parquet di `laporan.html` menjadi *"diulang 3 kali, hasilnya konsisten 2–4× lebih cepat"*, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:36 WIB] — Menambahkan Outro, Referensi, & Source Code ke Laporan
- **Tindakan:** Menambahkan bagian *Akhirnya Kita Sampai di Akhir Halaman*, Referensi (`Alifia Revan Prananda, S.Pd., M.Eng. (2026)`), dan Source Code (`github.com/McWooden/praktikum-big-data.git`) ke `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:40 WIB] — Cek Kelengkapan Format Laporan & Screenshot Spesifikasi Sistem
- **Pertanyaan:** Apakah format laporan sudah sesuai PDF, tambahkan screenshot spesifikasi sistem yang baru ditambah, dan cek screenshot mana yang belum dipakai beserta alasannya.

## [2026-12-03 09:41 WIB] — Memasang Ketiga Screenshot Benchmark CSV vs Parquet di Laporan
- **Tindakan:** Memasang `3-csv-vs-parquet.png`, `3-csv-vs-parquet-ii.png`, dan `3-csv-vs-parquet-iii.png` ke `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:42 WIB] — Rapikan Layout: Ketiga Benchmark CSV vs Parquet di Kolom Kanan
- **Tindakan:** Menumpuk ketiga gambar benchmark CSV vs Parquet di kolom kanan sejajar dengan `3-ringkasan-sebelum-vs-sesudah.png` di kolom kiri, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:44 WIB] — Membaca Gaya Bahasa Markdown di Notebook User
- **Permintaan:** Membaca sel Markdown di `2505060070_Sholahuddin Ahmad_Proyek.ipynb` agar gaya bahasa laporan & slide selaras dengan suara asli user (lebih santai/informal ala blog Medium).

## [2026-12-03 09:46 WIB] — Penulisan Ulang Laporan dengan Gaya Bahasa Asli User (Notebook)
- **Tindakan:** Menulis ulang `laporan.html` mengikuti pola kalimat santai/informal dari sel Markdown notebook user (termasuk analogi *checkpoint*, MA saham, daftar isi/dict, voucher keterlambatan, serta angka aktual Tahap 8: `45.740` order berisiko dan `6,19s` vs `6,14s` dengan AQE), lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:47 WIB] — Tambah Link `halohuddin.vercel.app`, Perbandingan Arch vs Ubuntu, & Grafik `uv` vs Conda
- **Tindakan:** Menambahkan link `https://halohuddin.vercel.app` di bawah banner, penjelasan perbedaan Arch Linux vs Ubuntu modul (`java-25` vs `java-11`, MongoDB Non-AVX, `sshd`), serta grafik perbandingan ukuran `uv` aktual (`760 MB` terukur pada `.venv`) vs estimasi Conda/Miniconda, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:48 WIB] — Ganti Aksen Warna ke Spring Green (`#00ff7f`)
- **Tindakan:** Mengganti warna aksen hijau (`#16a34a`) pada border callout, link banner, dan bar `uv` di `laporan.html` menjadi **Spring Green** (`#00ff7f`), lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:50 WIB] — Tambah Usulan Penggunaan `uv` untuk Tahun Ajaran Berikutnya
- **Tindakan:** Menambahkan catatan usulan penggunaan `uv` untuk praktikum Big Data tahun ajaran berikutnya di bawah grafik perbandingan `uv` vs Conda pada `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:50 WIB] — Tambah Perkiraan Kecepatan `uv` (~5–10× Lebih Cepat)
- **Tindakan:** Menambahkan perkiraan kecepatan *dependency resolution* & instalasi `uv` (~5–10× lebih cepat dibanding Conda) pada callout usulan di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:53 WIB] — Tambah Preview Arch Linux (Niri + Noctalia) & Catatan Perbandingan Ubuntu
- **Tindakan:** Menambahkan screenshot preview Arch Linux dengan *tiling window manager* (**Niri + Noctalia**), tabel/ringkasan perbandingan Ubuntu vs Arch Linux, serta catatan ringan bahwa minusnya di Linux tidak bisa main Valorant karena anti-cheat **Riot Vanguard** (*kernel-level Windows*).

## [2026-12-03 09:55 WIB] — Tambah Konteks Java 25 (Praktikum PBO & IntelliJ IDEA) di Troubleshooting Log
- **Tindakan:** Menambahkan catatan FYI pada Troubleshooting Log #1 di `laporan.html` bahwa default Java 25 dipakai untuk praktikum PBO dengan IntelliJ IDEA, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:57 WIB] — Hapus Titik di Akhir Paragraf (`laporan.html`)
- **Tindakan:** Menghapus titik di akhir setiap tag `<p>...</p>` pada `laporan.html` sesuai gaya penulisan user, lalu render ulang `Laporan.pdf`.

## [2026-12-03 09:58 WIB] — Hapus Duplikasi Callout & Tambah Progress Bar Visual di Laporan
- **Tindakan:** Menghapus duplikasi blok usulan `uv` / `preview-arch-linux.png` dan menambahkan 4 kartu *progress bar* Spring Green (Metode Pembatalan, Indeks MongoDB, Metrik Model MLlib, dan Studi Sumber Daya Spark) agar angka mudah dibaca sekilas.

## [2026-12-03 10:00 WIB] — Hapus Titik Akhir di Item List (`<li>`) Laporan
- **Tindakan:** Menghapus titik di akhir setiap item `<li>...</li>` (Troubleshooting Log, Rekomendasi, Referensi) pada `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:03 WIB] — Tambah Detail Laptop ASUS X441M (Intel Celeron N4000) di Laporan
- **Tindakan:** Menambahkan detail hardware **ASUS X441M (Intel Celeron N4000)** pada Bagian 1 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:30 WIB] — Perbaikan Kalimat & Penjelasan Alur Arsitektur di Laporan
- **Tindakan:** Mengganti *"cara lama pakai spreadsheet langsung menyerah"* menjadi *"kita sudah keberatan pakai spreadsheet lagi"* serta memperjelas alur 4 langkah arsitektur di Bagian 2 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:35 WIB] — Tambah Perbandingan Estimasi Hemat RAM Ubuntu VM vs Arch Native
- **Tindakan:** Menambahkan baris perbandingan estimasi RAM idle (~0,8–1,2 GB di Ubuntu VM vs ~0,4–0,6 GB di Arch + Niri native, hemat ~0,5–1 GB+) pada tabel perbandingan di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:40 WIB] — Tambah Nama Dosen PBO (Pak Imam Adi Nata) di Troubleshooting Log
- **Tindakan:** Menambahkan *"bersama Pak Imam Adi Nata"* pada Troubleshooting Log #1 di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:41 WIB] — Hapus Angka Redundan Sebelum "Tahap ..." di Subjudul Laporan
- **Tindakan:** Menghapus nomor bab redundan (`3. Tahap 1–2`, `5. Tahap 4`, dst.) pada `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:44 WIB] — Tambah Diagram Tren Omzet Bulanan (Tahap 4B) di Laporan
- **Tindakan:** Menambahkan grafik batang SVG tren omzet bulanan (`2026-01` s/d `2026-06`) beserta persentase pertumbuhan MoM (`-9,47%` di Februari, `+10,43%` di Maret) pada Tahap 4 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:47 WIB] — Tambah Chart Top 5 Kombinasi (Kota + COD) Tertinggi di Laporan
- **Tindakan:** Menambahkan progress bar chart untuk Top 5 kombinasi `(kota, COD)` (`Kebumen 29,34%`, `Yogyakarta 28,75%`, `Solo 27,99%`, `Semarang 27,40%`, `Purworejo 26,70%`) di Tahap 4 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 10:49 WIB] — Ubah Penjelasan Alur ETL Tahap 3 ke Bentuk List Berurutan
- **Tindakan:** Mengubah paragraf penjelasan alur pembersihan data Tahap 3 di `laporan.html` menjadi `<ol>` 4 langkah, lalu render ulang `Laporan.pdf`.

## [2026-12-03 12:57 WIB] — Pisah Subjudul Latar Belakang/Spesifikasi & Tahap 1/Tahap 2
- **Tindakan:** Memisahkan bagian *1. Latar Belakang* dan *2. Spesifikasi Mesin*, menomori ulang *3. Arsitektur & Bukti 5V*, serta memisahkan *Tahap 1* dan *Tahap 2* di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:00 WIB] — Cek Syarat Isi Laporan di PDF Bagian 9
- **Pertanyaan:** Apakah ada pertanyaan khusus terpisah untuk laporan di PDF soal?
- **Jawaban:** Tidak ada pertanyaan khusus terpisah—PDF Bagian 9 hanya mewajibkan 8–12 halaman berisi latar belakang, arsitektur, ringkasan tiap tahap, tabel hasil utama (kualitas data, CSV vs Parquet, metrik model, studi sumber daya), pemetaan 5V, troubleshooting log, serta rekomendasi & rencana scaling. Semuanya sudah lengkap di `Laporan.pdf` (12 halaman).

## [2026-12-03 13:05 WIB] — Gambar Ulang Diagram Arsitektur & Ubah Alur ke List
- **Tindakan:** Mengubah paragraf alur arsitektur Bagian 3 menjadi list berurutan 4 langkah dan menggambar ulang diagram SVG arsitektur 3 baris agar jalur `Model Tersimpan (HDFS)` -> `Structured Streaming` -> `Keluaran Analitik` terlihat jelas tanpa panah ambigu, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:09 WIB] — Koreksi Pernyataan Java 25 di Bagian Spesifikasi Laporan
- **Tindakan:** Menghapus pernyataan *"di Arch default Java-nya sudah Java 25"* di Bagian 2 `laporan.html` (diganti menjadi *"saya harus mengunci `JAVA_HOME` ke `java-11-openjdk`"*), lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:14 WIB] — Redesign Diagram Arsitektur: Filled Cards + Subtle Shadow + Palet Warna Konsisten
- **Tindakan:** Mengubah kartu diagram arsitektur (dan bar merah chart 4B) di `laporan.html` dari border menjadi *solid filled background* + drop shadow halus dengan palet: Abu-abu (Input), `springgreen` (HDFS & Model), `royalblue` (Spark Engine), `tomato` (MongoDB & penurunan), dan `darkorange` (Analitik & Output), lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:16 WIB] — Klarifikasi Fokus Profil 360 vs Pembatalan (Varian 0)
- **Pertanyaan:** Di arsitektur & 5V, apakah fokus kita Profil 360 atau Pembatalan sesuai Varian 0?
- **Jawaban:** **Dua-duanya ada, tapi fokus bisnisnya tetap Pembatalan & Logistik (Varian 0).** Profil 360 adalah tugas wajib semua mahasiswa di Tahap 5 MongoDB (yang juga memuat `tingkat_pembatalan_persen`), sedangkan **Value** dan benang merah proyek Anda berpusat pada pembatalan & logistik.

## [2026-12-03 13:18 WIB] — Penjelasan Detail Panah Diagram Arsitektur
- **Pertanyaan:** Mengapa ada panah putus-putus `HDFS Raw` -> `MongoDB`, dan apakah `Structured Streaming` menebak memakai model yang sudah di-training?
- **Jawaban:** Panah putus-putus `HDFS Raw` -> `MongoDB` menunjukkan `pelanggan.json` & `produk.json` dimuat langsung ke MongoDB (sedangkan Profil 360 dari `HDFS Curated`). Ya, `Structured Streaming` memuat ulang model yang sudah dilatih di batch lewat `PipelineModel.load()` dari HDFS untuk menebak `risiko_batal`.

## [2026-12-03 13:22 WIB] — Tujuan Koleksi `pelanggan`, `produk`, & `profil_pelanggan` di Tahap 5
- **Pertanyaan:** Tujuan memuat `pelanggan` & `produk` di Tahap 5, serta kapan `profil_pelanggan` (360) disimpan.
- **Jawaban:** `pelanggan` & `produk` dimuat di Tahap 5 untuk membuktikan penyimpanan dokumen skema bervariasi + 5 operasi query NoSQL (`$exists`, `tags`, dll.). `profil_pelanggan` disimpan di Tahap 5 (batch 5.000 dokumen) untuk uji indeks `pelanggan_id` (`52 ms` -> `1 ms`) dan simulasi *lookup* API.

## [2026-12-03 13:25 WIB] — Penjelasan Sederhana: Variety pada `produk.json` (Tahap 2)
- **Pertanyaan:** Apa maksud *"atribut khusus hanya ada 100% di kategori tertentu, sedangkan array opsional tags muncul acak di ~30% produk"*?
- **Jawaban:** Artinya tiap kategori produk punya kolom yang berbeda-beda (Buku punya `penerbit`, Elektronik punya `garansi_bulan` & `voltase`, Fashion punya `ukuran` & `bahan`, Makanan punya `kadaluarsa_hari`), dan label `tags` hanya muncul di ~30% produk. Keragaman struktur inilah bukti nyata **Variety**.

## [2026-12-03 13:27 WIB] — Ubah Tahap 2 Laporan ke Bentuk List & Bahasa Sederhana
- **Tindakan:** Mengubah paragraf Tahap 2 di `laporan.html` menjadi list 3 poin (`StructType`, Deteksi Outlier `qty`, dan Keragaman `produk.json` *"tidak semua produk punya kolom yang sama, makanya pakai JSON"*), lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:31 WIB] — Penjelasan Sederhana Rumus Kuantil + IQR (`Q3 + 1.5 × IQR = 12.0`)
- **Pertanyaan:** Apa maksud rumus `Q3 + 1.5 × IQR = 12.0` dan bagaimana kita sadar ada `999`?
- **Jawaban:** Dari 2 juta baris tidak mungkin dicek manual satu per satu. Karena `qty` normalnya `1–7` (`Q1=2`, `Q3=6`, `IQR=4`), rumus standar `Q3 + 1.5 × IQR` menghasilkan batas wajar `12.0`. Saat disaring `qty > 12.0`, otomatis tertangkap `1.063` transaksi ekstrem bernilai `999`.

## [2026-12-03 13:33 WIB] — Tambah Penjelasan Dasar `qty 1–7` & `Q1/Q3/IQR` di Laporan Tahap 2
- **Tindakan:** Menambahkan dasar angka (`qty` normal `1–7`, `Q1=2`, `Q3=6`, `IQR=4` -> batas `12.0`) pada poin Deteksi Outlier di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:37 WIB] — Hapus Titik Akhir di Semua Caption Gambar (`laporan.html`)
- **Tindakan:** Menghapus titik di akhir semua `<div class="caption">...</div>` pada `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:39 WIB] — Merapikan Alur Penjelasan -> Gambar di Tahap 4 Laporan
- **Tindakan:** Memecah Tahap 4 di `laporan.html` menjadi 3 sub-bagian (*Analisis Inti 4A–4E*, *Varian 0: 4F*, *Varian 0: 4G & 4H*) agar setiap penjelasan langsung diikuti visualisasinya, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:45 WIB] — Konfirmasi Kelengkapan Bukti Tahap 4
- **Pertanyaan:** Apakah di Tahap 4 ada yang belum difotokan atau memang hanya hal tertentu saja yang diminta?
- **Jawaban:** Sudah lengkap. Di Tahap 4, soal hanya mewajibkan grafik untuk **4G** (`jarak_km`), sedangkan sisanya cukup diringkas di laporan (ditambah chart 4B, 4F, dan screenshot 4H yang sudah ada). Detail tabel lengkap `4A–4E` bisa langsung ditunjukkan di Notebook saat presentasi.

## [2026-12-03 13:47 WIB] — Konfirmasi Chart Tren Omzet Bulanan (4B)
- **Catatan:** Tren omzet bulanan tidak wajib di-screenshot di soal, namun chart 4B yang sudah terpasang di laporan menjadi nilai tambah visual.

## [2026-12-03 13:49 WIB] — Penjelasan Fungsi `toLocalIterator()` (Tahap 5)
- **Pertanyaan:** Apa fungsi `toLocalIterator()`?
- **Jawaban:** Berbeda dengan `collect()` yang menarik seluruh 50.000 baris sekaligus ke RAM, `toLocalIterator()` mengalirkan data partisi demi partisi secara bertahap sehingga aman dipotong per 5.000 dokumen untuk `insert_many` ke MongoDB tanpa membebani RAM.

## [2026-12-03 13:50 WIB] — Tambah Penjelasan `toLocalIterator()` di Tahap 5 Laporan
- **Tindakan:** Menambahkan catatan *(biar masuknya bertahap, soalnya kalau langsung dimasukkan semua RAM saya jebol)* pada penjelasan `toLocalIterator()` di Tahap 5 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:53 WIB] — Ubah Penjelasan Query 1 & 2 Tahap 6 ke List + Arti `complete + memory sink`
- **Tindakan:** Mengubah paragraf Tahap 6 di `laporan.html` menjadi list 2 query beserta penjelasan `complete` (perbarui seluruh tabel ringkasan) + `memory` sink (simpan di RAM untuk `spark.sql()`), lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:54 WIB] — Tambah Catatan Mode `update` Tidak Bisa di-Query SQL Langsung
- **Tindakan:** Menambahkan catatan *(soalnya kalau pakai mode `update` tidak bisa di-query langsung pakai SQL)* di Query 1 Tahap 6 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:56 WIB] — Tambah Kesimpulan Pemisahan Data Utama & Anomali di Query 2 Tahap 6
- **Tindakan:** Menambahkan *"jadi data aliran utama dan data anomalinya terpisah"* pada Query 2 Tahap 6 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 13:58 WIB] — Penjelasan Keputusan Sampel Latih 25% & Test Set 20% (Tahap 7)
- **Pertanyaan:** Maksud, kepentingan, dan asal keputusan *"Model dilatih dengan Pipeline pada sampel 25% (hemat RAM 1536m) dan diuji di 20% test set yang bersih"*?
- **Jawaban:** Berasal dari aturan **PDF Bagian 4.3** (boleh memakai sampel untuk pelatihan, asal evaluasi akhir memakai pemisahan latih/uji bersih). Data dibagi 80% latih / 20% uji; dari 80% latih diambil sampel 25% (~400k baris) agar RAM `1536m` tidak jebol saat melatih Random Forest, sementara evaluasi tetap pada 20% test set bersih agar hasilnya jujur.

## [2026-12-03 14:00 WIB] — Perjelas Kalimat Pembuka Tahap 7 di Laporan
- **Tindakan:** Memperjelas alasan pembagian 80/20, sampel latih 25% (~400 ribu baris) untuk hemat RAM `1536m`, dan evaluasi pada 20% data uji bersih di Tahap 7 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 14:03 WIB] — Pisah & Perjelas Paragraf Model 1 di Tahap 7 Laporan
- **Tindakan:** Memisahkan penjelasan sampling 80/20 dan penjelasan Model 1 (buang `Dikembalikan` agar biner Selesai/Batal + alasan `weightCol` karena `Accuracy` menipu pada kelas tidak seimbang) di Tahap 7 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 14:06 WIB] — Koreksi Frasa "Accuracy Saja Bisa Menyesatkan" di Tahap 7 Laporan
- **Tindakan:** Mengubah *"bisa menipu"* menjadi *"bisa menyesatkan"* pada Tahap 7 `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 14:10 WIB] — Sesuaikan Penjelasan `Accuracy` & `weightCol` dengan Gaya User
- **Tindakan:** Mengganti narasi *"model yang malas"* di Tahap 7 `laporan.html` dengan penjelasan asli user (proporsi 80% selesai membuat model lebih pintar menebak selesai, sehingga `weightCol` dipakai agar kelas batal dipelajari dengan usaha sebanding), lalu render ulang `Laporan.pdf`.

## [2026-12-03 14:13 WIB] — Tambah Kalimat Penutup "Jadi..." pada Model 1 di `laporan.html`
- **Tindakan:** Menambahkan *", jadi di setiap iterasi penyesuaian bobot dan rumusnya untuk menangkap kelas batal ikut diperkuat"* pada Model 1 di `laporan.html` (belum render PDF sesuai permintaan).

## [2026-12-03 14:14 WIB] — Perjelas Alasan Memilih Model 2 dibanding Model 3 (RFM) di `laporan.html`
- **Tindakan:** Menambahkan penjelasan *Recency, Frequency, Monetary* pada perbandingan Model 2 vs Model 3 di Tahap 7 `laporan.html` (belum render PDF).

## [2026-12-03 14:17 WIB] — Pecah Kesimpulan Tahap 7 Menjadi List + Arti Metrik (`AUC`, `F1`, `RMSE`, `R²`)
- **Tindakan:** Mengubah paragraf kesimpulan metrik Tahap 7 di `laporan.html` menjadi 4 poin list dengan penjelasan arti `AUC`, `F1`, `RMSE`, dan `R²` dalam bahasa sederhana (belum render PDF).

## [2026-12-03 14:19 WIB] — Klarifikasi Asal Angka Eksperimen Peningkatan (`0.6084` / `0.6262`)
- **Pertanyaan:** Dari mana asal `Eksperimen Peningkatan: ... menaikkan AUC RF menjadi 0.6084 dan F1 menjadi 0.6262`?
- **Jawaban:** Berasal langsung dari **output Cell 3 Tahap 7** di notebook user (`Eksperimen RF (50, d=8 + FE) -> AUC: 0.6084 | F1: 0.6262`), yang merupakan tugas wajib 1 eksperimen peningkatan di Tahap 7 (menambah fitur `flag_cod` & `rasio_jarak_berat` + tuning `numTrees=50, maxDepth=8`).

## [2026-12-03 14:22 WIB] — Tambah Penanda `(Cell 3 Tahap 7)` di Laporan
- **Tindakan:** Menambahkan `(Cell 3 Tahap 7)` pada poin Eksperimen Peningkatan di `laporan.html`.

## [2026-12-03 14:24 WIB] — Tambah Contoh Rumus `LinearRegression` & Cara Kerja `RandomForestRegressor`
- **Tindakan:** Menambahkan contoh rumus `lama_kirim = a×jarak + b×berat + ...` dan penjelasan `RandomForestRegressor` (kumpulan pohon `if-else` yang merata-ratakan tebakan hari) pada Model 2 di `laporan.html`.

## [2026-12-03 14:25 WIB] — Penjelasan Verifikasi `PipelineModel.load()` (0 Selisih)
- **Pertanyaan:** Apa maksud *"Kedua model disimpan ke HDFS lalu dimuat kembali dengan `PipelineModel.load()`, hasilnya 0 selisih prediksi (identik 100%)"*?
- **Jawaban:** Memastikan model yang disimpan ke HDFS tidak rusak/berubah saat dibuka lagi. Tebakan model sebelum disimpan dan sesudah dimuat ulang pada 100 data uji sama persis (`0` baris berbeda), sehingga aman dipakai langsung di Tahap 8 tanpa melatih ulang.

## [2026-12-03 14:27 WIB] — Tambah Penjelasan `PipelineModel.load()` Tidak Rusak/Berubah di Laporan
- **Tindakan:** Menambahkan *"artinya model yang sudah disimpan ke HDFS tidak rusak atau berubah dengan bukti hasilnya sama persis, sehingga bisa langsung dipakai di Tahap 8"* pada poin Verifikasi Simpan & Muat Ulang di `laporan.html`.

## [2026-12-03 14:28 WIB] — Pisahkan Tahap 8 dengan Rekomendasi Bisnis & Rencana Scaling
- **Tindakan:** Memisahkan `<h2>Rekomendasi Bisnis & Rencana Scaling 1.000×</h2>` menjadi bagian tersendiri dari `<h2>Tahap 8: Integrasi, Studi Sumber Daya, & Troubleshooting Log</h2>` di `laporan.html`.

## [2026-12-03 14:33 WIB] — Penjelasan `RF + FE Tuning` vs `RF Baseline`
- **Pertanyaan:** Apa arti `RF + FE Tuning` vs `RF Baseline` dan mengapa hasilnya mirip?
- **Jawaban:** `RF Baseline` adalah Random Forest awal (`numTrees=30, maxDepth=6`), sedangkan `RF + FE Tuning` adalah eksperimen peningkatan (Cell 3 Tahap 7) dengan tambahan fitur `flag_cod` & `rasio_jarak_berat` + `numTrees=50, maxDepth=8`. Hasilnya mirip (`0.6079` -> `0.6084`) karena pola pembatalan di dataset memang bersifat linear (lebih cocok ke `LogisticRegression`).

## [2026-12-03 14:36 WIB] — Penjelasan Tahap 8: Pesanan COD 7 Hari (`0.6615`) & AQE (`4 vs 200`)
- **Pertanyaan:** Dari mana angka pesanan COD 7 hari (`0.6615`) dan apa arti kalimat `shuffle.partitions = 4 vs 200` dengan AQE?
- **Jawaban:** Pesanan COD 7 hari (`ORD9163438`, Magelang, `risiko_batal = 0.6615`) berasal langsung dari baris teratas output Cell 1 Tahap 8 di notebook. Sedangkan waktu `4` (`6,19s`) vs `200` (`6,14s`) hampir sama karena `Adaptive Query Execution (AQE)` otomatis menggabungkan partisi kosong sehingga di Spark UI cukup berjalan `1/1` dan `2/2` task.

## [2026-12-03 14:39 WIB] — Finalisasi Tahap 8 Laporan & Render `Laporan.pdf`
- **Tindakan:** Memperjelas Tahap 8 (`Cell 1 Tahap 8`, `ORD9163438`, dan alasan AQE membuat 4 vs 200 partisi hampir sama) di `laporan.html`, lalu render ulang `Laporan.pdf`.

## [2026-12-03 14:41 WIB] — Update `slide.html` & Render `Slide.pdf` Senada dengan Laporan
- **Tindakan:** Memperbarui `proyek-akhir/draft/slide.html` dengan font **Outfit**, banner `banner-huddin.jpg`, palet warna (`springgreen`, `royalblue`, `tomato`, `darkorange`), progress bar, dan angka aktual terbaru, lalu render ke `2505060070_Sholahuddin Ahmad_Slide.pdf` (10 slide).

## [2026-12-03 14:49 WIB] — Diskusi Perbaikan Desain Slide (12 Slide Minimalis + Cek Marketplace Skill)
- **Pertanyaan:** Adakah skill membuat PPT minimalis, dan bagaimana menampung seluruh gambar/konten `laporan.html` dalam batas 12 slide tanpa terasa sempit/susah dibaca?
- **Tindakan:** Mengecek Agent Marketplace untuk skill/plugin presentasi dan merancang ulang pembagian **12 slide penuh** (saat ini baru 10 slide) dengan prinsip *1 insight + visual besar* per slide.

## [2026-12-03 14:57 WIB] — Rombak `slide.html` (12 Slide Minimalis) + Cek Plugin `gslides`
- **Tindakan:** Merombak `proyek-akhir/draft/slide.html` menjadi tepat **12 slide minimalis** senada `laporan.html` (font `Outfit`, `banner-huddin.jpg`, aksen `springgreen`, `royalblue`, `tomato`, `darkorange`, progress bar, diagram arsitektur, dan seluruh screenshot inti proyek), lalu render ulang ke `2505060070_Sholahuddin Ahmad_Slide.pdf` (`12` halaman, `960 x 540 pts`, verifikasi visual semua 12 halaman).
- **Kendala Google Slides (`gslides`):** Akun `halohuddin@gmail.com` sudah terhubung di plugin `gslides`, namun eksekusi CLI (`gslides-999922155`) gagal `Illegal instruction (core dumped)` (`SIGILL` di `x_cgo_getstackbound+34: vxorps %xmm0,%xmm0,%xmm0`) karena prosesor `Intel Celeron N4000` tidak mendukung instruksi AVX.

## [2026-12-03 15:06 WIB] — Fokus Slide Benchmark (3 Foto) & Tambah Blok `Pertimbangan` di Semua Tahap
- **Permintaan User:** Tampilkan ketiga foto benchmark CSV vs Parquet (bukan memperbesar teks `"2–4× Lebih Cepat"`), serta tambahkan poin-poin **Pertimbangan** di tahap pembersihan dan seluruh tahap lain sebagai pemantik tanya dosen/asprak (untuk nanti dipindah ke `laporan.html`).
- **Tindakan:** Mengganti panel kanan Slide 6 dengan ketiga screenshot uji (`3-csv-vs-parquet.png`, `3-csv-vs-parquet-ii.png`, `3-csv-vs-parquet-iii.png`), menambahkan blok **Pertimbangan** (dengan aksen `springgreen`, `royalblue`, `darkorange`, `tomato`) di Slide 5–12 (Tahap 1–8), lalu render ulang dan verifikasi visual `2505060070_Sholahuddin Ahmad_Slide.pdf` (`12` halaman, `3.221.688 bytes`).
