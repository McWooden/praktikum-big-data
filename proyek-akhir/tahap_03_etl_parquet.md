# Panduan Tahap 3 — ETL dan Penyimpanan Kolumnar (Parquet)

## Tujuan
Membersihkan data transaksi sesuai temuan Tahap 2, menambah kolom turunan, menyimpan hasil ke HDFS dalam format Parquet terpartisi, dan membandingkan efisiensi CSV vs Parquet.

## Langkah yang Harus Anda Kerjakan
1. **Pembersihan Data (Sesuai Keputusan Kita):**
   - Deduplikasi `order_id`: `dropDuplicates(["order_id"])`.
   - Buang baris dengan `qty` atau `harga_satuan` kosong (`NaN`/`null`) — *Opsi 3A*.
   - Buang baris dengan `harga_satuan <= 0` — *Opsi 3D*.
   - Buang outlier `qty` di atas batas atas IQR (misal `qty > batas_atas` atau `qty == 999`) — *Opsi 3E*.
   - Normalisasi penulisan `kota` dengan `F.initcap(F.trim(F.col("kota")))`.
   - *(Jelaskan alasan setiap aturan di sel Markdown).*
2. **Kolom Turunan:**
   - `total_nilai` = `qty * harga_satuan * (1 - diskon_persen / 100.0)`
   - `bulan` (misal `F.date_format("tanggal", "yyyy-MM")`)
   - `hari_dalam_minggu` (`F.dayofweek("tanggal")` atau `F.date_format("tanggal", "EEEE")`)
   - `flag_batal` (`1` jika `status_pesanan == "Dibatalkan"`, else `0`)
3. **Simpan ke HDFS Parquet:**
   - Simpan ke `hdfs://localhost:9000/user/kaky/tidarmart/curated/transaksi_parquet` dengan **`.partitionBy("bulan")`** (*Opsi P1* — jelaskan justifikasinya).
4. **Komparasi CSV vs Parquet:**
   - Bandingkan ukuran di HDFS (`hdfs dfs -du -h`) antara `raw/transaksi` (CSV) vs `curated/transaksi_parquet` (Parquet).
   - Ukur waktu eksekusi 1 query agregasi yang sama pada CSV vs Parquet, sajikan dalam tabel.
5. **Laporan Sesudah Pembersihan:**
   - Tampilkan tabel profil *"Sesudah Pembersihan"* berdampingan dengan *"Sebelum Pembersihan"*.

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan tabel perbandingan CSV vs Parquet** (ukuran + waktu query) untuk bukti **Volume** & **Optimasi** di Laporan & Slide.
- 📸 **Simpan tabel Sebelum vs Sesudah Pembersihan** untuk bukti **Veracity**.
