# Aturan Main, Larangan, & Checklist Dokumentasi Proyek Akhir

Dokumen ini menjadi pengingat wajib selama pengerjaan **TidarMart Data Platform** agar solusi kita **patuh pada aturan PDF soal**, **tidak kena pengurangan nilai**, dan **semua bukti dokumentasi terkumpul sejak awal**.

---

## 1. Larangan Keras (DON'Ts — Pelanggaran Mengurangi Nilai)

1. **Generator Data:**
   - ❌ **JANGAN** mengubah kode apa pun di `generator_data_proyek.py` selain baris `NPM = "2505060070"`.
   - ❌ **JANGAN** meng-upload folder `data_proyek/` (±200 MB) ke Google Drive pengumpulan (cukup script generator dan NPM).
2. **Batasan Memori & Spark:**
   - ❌ **JANGAN** memanggil `.toPandas()` atau `.collect()` pada DataFrame **lebih dari 10.000 baris**. Gunakan agregasi dulu, `limit()`, `sample()`, atau `toLocalIterator()` (untuk batch MongoDB).
   - ❌ **JANGAN** memuat seluruh data ke dalam satu DataFrame Pandas.
   - ❌ **JANGAN** mengubah konfigurasi wajib di bawah minimum (`appName='TidarMart'`, `master('local[2]')`, `spark.driver.memory='1536m'`, `spark.sql.shuffle.partitions='4'`, `spark.sql.adaptive.enabled='true'`). *(Kecuali saat eksperimen perbandingan Tahap 8, lalu kembalikan lagi).*
   - ❌ **JANGAN** membiarkan `cache()`/`persist()` aktif setelah selesai — wajib `unpersist()` dan hanya dipakai jika terbukti bermanfaat.
3. **Skema, Library, & Model:**
   - ❌ **JANGAN** memakai `inferSchema=True` untuk sumber **JSON** atau **Streaming** (wajib `StructType` eksplisit).
   - ❌ **JANGAN** memakai library di luar environment praktikum (kecuali `matplotlib` dan `seaborn` untuk visualisasi agregasi kecil).
   - ❌ **JANGAN** melatih Random Forest dengan `numTrees > 50` atau `maxDepth > 8`.
   - ❌ **JANGAN** memasukkan fitur *data leakage* (turunan langsung dari kolom target) ke dalam model ML.
4. **Kebersihan Eksekusi & Kebijakan Data:**
   - ❌ **JANGAN** membiarkan query *Structured Streaming* tetap hidup di akhir notebook (wajib `.stop()`).
   - ❌ **JANGAN** mengarang/memasukkan harga palsu pada data `NaN` atau harga negatif (sesuai keputusan kita: buang baris rusak <1%).
   - ❌ **JANGAN** membiarkan `mongodb.service` menyala saat masuk Tahap 7 (matikan dulu untuk hemat RAM).

---

## 2. Kewajiban Utama (DOs)

1. **Notebook Mandiri & Reproducible (`2505060070_Sholahuddin Ahmad_Proyek.ipynb`):**
   - ✅ Sel pertama berisi inisialisasi env Arch Linux (`JAVA_HOME=/usr/lib/jvm/java-11-openjdk`, `SPARK_LOCAL_IP`, `PYSPARK_PYTHON`) + konfigurasi Spark Bagian 4.2 secara lengkap.
   - ✅ Setiap tahap (1–8) diawali sel Markdown **Tujuan** dan diakhiri sel Markdown **Interpretasi & Ringkasan**.
   - ✅ Setiap analisis batch (A–E dan Varian 0: F, G, H) ditutup dengan **1 kalimat interpretasi bisnis**.
   - ✅ Seluruh sel wajib bisa dijalankan ulang dari atas ke bawah (*Restart & Run All*) tanpa error dengan seluruh output tersimpan.
2. **Alur Data & Konsistensi:**
   - ✅ Baca data batch dari HDFS (`hdfs://localhost:9000/user/kaky/tidarmart/...`), bukan dari path lokal.
   - ✅ Beri komentar penjelas pada keputusan khusus:
     - Metode Kuantil + IQR pada profiling outlier `qty` (Tahap 2).
     - Penggunaan `outputMode("complete")` + `format("memory")` persis pola Pertemuan 10 & alasan folder lokal pada Streaming (Tahap 6).
     - Alasan memilih Model 2 Regresi `lama_kirim_hari` dibanding Model 3 K-Means (Tahap 7).
3. **Git / Riwayat Versi & Living Log:**
   - ✅ Lakukan *commit* berkala per tahap/fase sesuai anjuran soal agar progres pengerjaan terlacak.
   - ✅ **Aturan Living Log (`living-log.md`):** Setiap pertanyaan Huddin terkait `proyek-akhir` wajib dicatat di `living-log.md` beserta **tanggal dan jamnya** (jika masih bertanya di topik yang sama, cukup dicatat rentang waktunya dari kapan sampai kapan).

---

## 3. Checklist Bukti & Dokumentasi (Wajib Dikumpulkan Sepanjang Jalan)

Centang setiap item saat sudah dihasilkan agar tidak perlu mengulang eksekusi di akhir:

### A. Output Teks & Terminal
- [ ] **Info Generator:** Catat `NPM`, `SEED`, `VARIAN` ke `2505060070_Sholahuddin Ahmad_Info.txt`.
- [ ] **HDFS Tahap 1:** Output `hdfs dfs -du -h /user/kaky/tidarmart` dan `hdfs fsck /user/kaky/tidarmart` (bukti Volume, jumlah blok, replikasi = 1).
- [ ] **Profil Veracity (Tahap 2 & 3):** Tabel ringkasan *Sebelum vs Sesudah Pembersihan* + statistik keragaman atribut `produk.json` (Variety).
- [ ] **Benchmark CSV vs Parquet (Tahap 3):** Tabel ukuran HDFS & waktu eksekusi 1 query agregasi yang sama.
- [ ] **Hasil Analitik & `explain()` (Tahap 4):** Output A–E + F, G, H (Varian 0), bukti hasil Analisis E (Spark SQL) identik dengan DataFrame, dan perbandingan `.explain()`.
- [ ] **MongoDB (Tahap 5):** Bukti `explain()` query `pelanggan_id` **tanpa indeks vs dengan indeks**, plus output 5 operasi wajib.
- [ ] **Streaming (Tahap 6):** Output agregasi window **sebelum vs sesudah** file batch baru masuk, serta bukti file sink anomali (`P99.9`).
- [ ] **MLlib (Tahap 7):** Tabel metrik Model 1 & Model 2, hasil eksperimen peningkatan, dan bukti `PipelineModel.load` menghasilkan prediksi identik.
- [ ] **Integrasi & Resource (Tahap 8):** Output skor risiko pembatalan pada data stream + tabel perbandingan waktu `shuffle.partitions = 4 vs 200`.

### B. Tangkapan Layar & Visual (Harus Diambil Saat Proses Berjalan!)
- [ ] **Screenshot Grafik Varian 0 (Tahap 4G):** Grafik tingkat pembatalan per bucket `jarak_km` (bisa disimpan sebagai PNG untuk Laporan & Slide).
- [ ] **Screenshot Spark UI `http://localhost:4040` (Tahap 8):** **WAJIB diambil sebelum `spark.stop()`!** Tunjukkan tab *Stages/Tasks* pada studi sumber daya (`shuffle.partitions = 4 vs 200`).
- [ ] **Screenshot / Output NameNode Web UI atau `hdfs fsck` (opsional penguat Tahap 1).**
- [ ] **Diagram Arsitektur Akhir:** Gambar/diagram alur end-to-end (Sumber Data → HDFS Raw & Curated → Spark Batch & Streaming → MongoDB → MLlib Models → Output Analitik) untuk Laporan & Slide.

### C. Catatan Troubleshooting & Luaran Akhir
- [ ] **Troubleshooting Log (min. 3 masalah nyata):** Catat error/kendala + solusinya di `living-log.md` (contoh awal: `Java 25 vs Java 11`, `MongoDB Non-AVX`, plus kendala nyata saat eksekusi nanti).
- [ ] **Berkas Final di Folder Pengumpulan:**
  - [ ] `2505060070_Sholahuddin Ahmad_Proyek.ipynb`
  - [ ] `2505060070_Sholahuddin Ahmad_Laporan.pdf` (8–12 halaman)
  - [ ] `2505060070_Sholahuddin Ahmad_Slide.pdf` (maks 12 slide)
  - [ ] `2505060070_Sholahuddin Ahmad_Demo.mp4` (3–5 menit, direkam saat pipeline berjalan)
  - [ ] `2505060070_Sholahuddin Ahmad_Info.txt`
