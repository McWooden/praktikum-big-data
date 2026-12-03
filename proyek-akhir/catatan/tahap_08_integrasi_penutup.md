# Panduan Tahap 8 — Integrasi, Optimasi Sumber Daya, & Penutup

## Tujuan
Menyatukan pipeline batch + streaming, melakukan studi performa Spark UI, mencatat *troubleshooting log*, dan menyusun rekomendasi bisnis serta rencana *scaling* 1.000×.

## Langkah yang Harus Anda Kerjakan
1. **Integrasi Batch & Streaming:**
   - Muat `PipelineModel` Model 1 terbaik dari HDFS (`/user/kaky/tidarmart/models/...`).
   - Terapkan `.transform(df_stream)` pada data streaming baru (`stream_input`).
   - Ekstrak probabilitas batal (`vector_to_array(F.col("probability"))[1]`), filter pesanan berisiko tinggi (misal `risiko_batal >= 0.5`), dan tulis ke sink terpisah (Parquet/CSV), lalu hentikan query (`query.stop()`).
2. **Studi Sumber Daya & Spark UI (`http://localhost:4040`):**
   - Jalankan 1 pekerjaan berat (misal Multi-Join `transaksi + produk + pelanggan` + agregasi omzet & pembatalan per kota-kategori).
   - Bandingkan waktu eksekusi pada **`spark.sql.shuffle.partitions = 4` vs `200`** (sajikan dalam tabel).
   - **WAJIB:** Buka **`http://localhost:4040`** di browser **sebelum `spark.stop()`**, ambil **screenshot tab Stages/Tasks**, dan jelaskan 1 temuan Anda.
3. **Troubleshooting Log (Minimal 3 Masalah Nyata):**
   - Ambil dari `catatan_perjalanan.md` (misal: konflik Java 25 vs Java 11, MongoDB Non-AVX `Illegal instruction`, penanganan *class imbalance* / batas memori `1536m`).
4. **Rekomendasi Bisnis & Rencana Scaling 1.000×:**
   - Tuliskan **3 rekomendasi bisnis berbasis angka** dari hasil Varian 0 & MLlib.
   - Jelaskan arsitektur jika data membesar **1.000×** (~2 miliar baris): komponen apa yang berubah (HDFS multi-node/S3, Spark on YARN/K8s, Apache Kafka, MongoDB Sharded Cluster) dan mengapa.
5. **Penutupan:** Jalankan `spark.stop()` di sel paling akhir.

## Pengingat Dokumentasi & Screenshot (KRITIS!)
- 📸 **Screenshot Spark UI `http://localhost:4040`** (ambil sebelum `spark.stop()`!).
- 📸 **Buat Diagram Arsitektur Akhir** (untuk Laporan & Slide).
- 🎥 **Rekam Video Demo (3–5 menit)** menunjukkan pipeline berjalan (termasuk streaming & load model).
- 📄 Susun `2505060070_Sholahuddin Ahmad_Laporan.pdf` (8–12 hal) dan `2505060070_Sholahuddin Ahmad_Slide.pdf` (maks 12 slide).
