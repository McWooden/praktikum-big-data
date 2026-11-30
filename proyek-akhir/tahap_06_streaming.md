# Panduan Tahap 6 — Pemrosesan Real-Time (*Structured Streaming*)

## Tujuan
Membangun pipeline *Structured Streaming* untuk mengolah 20 micro-batch transaksi baru (`stream_input/`), menghitung agregasi window waktu, dan mendeteksi anomali nilai transaksi secara *real-time*.

## Keputusan Desain Kita (Catat di Markdown)
- **Sumber Folder Lokal (`stream_staging/`):** Dipilih agar simulasi penambahan file & *live demo* di kelas berjalan cepat tanpa latensi HDFS.
- **Mode `complete` + `memory` sink (persis pola Pertemuan 10):** Dipakai untuk agregasi window agar hasil akumulasi dapat langsung di-query dengan `spark.sql(...)` sebelum dan sesudah batch baru masuk.
- **Mode `append` + file sink Parquet:** Dipakai untuk deteksi anomali *stateless* (`total_nilai > P99.9`).

## Langkah yang Harus Anda Kerjakan
1. Siapkan folder lokal `stream_staging/` (kosongkan dulu agar *reproducible*).
2. Hitung ambang batas statistik **persentil 99,9** (`P99.9`) dari `total_nilai` pada data batch Parquet (Tahap 3).
3. Definisikan `readStream` dengan **skema eksplisit `StructType`** dan `maxFilesPerTrigger = 2`.
4. **Query 1 (Agregasi Window 1 Jam per Kota):**
   - `groupBy(F.window("tanggal", "1 hour"), "kota").agg(...)`
   - `writeStream.outputMode("complete").format("memory").queryName("stream_window_kota").start()`
5. **Query 2 (Deteksi Anomali Real-Time):**
   - Filter `total_nilai > ambang_p999` → `writeStream.outputMode("append").format("parquet")` ke folder output + `checkpointLocation` terpisah.
6. **Bukti Penambahan Data (Sebelum vs Sesudah):**
   - Salin `stream_01.csv` s/d `stream_10.csv` ke `stream_staging/` → panggil `.processAllAvailable()` → tampilkan `spark.sql("SELECT * FROM stream_window_kota ...")` (**Hasil Sebelum**).
   - Salin `stream_11.csv` s/d `stream_20.csv` ke `stream_staging/` → panggil `.processAllAvailable()` → tampilkan `spark.sql(...)` lagi (**Hasil Sesudah** — buktikan jumlah pesanan & omzet bertambah!).
7. **Hentikan Semua Query:** Panggil `query.stop()` untuk semua query aktif dan verifikasi `spark.streams.active == []`.

## Pengingat Dokumentasi & Screenshot
- 📸 **Tangkap output "Sebelum vs Sesudah"** sebagai bukti **Velocity** pada 5V di Laporan & Slide.
