# Panduan Tahap 4 — Analitik Batch (DataFrame, Join, Window, Spark SQL)

## Tujuan
Menjawab 5 analisis inti (`A–E`) dan 3 Pertanyaan Bisnis Khusus **VARIAN 0 (`F, G, H`)** menggunakan data Parquet bersih.

> [!IMPORTANT]
> **Setiap analisis (`A–H`) WAJIB ditutup dengan 1 kalimat interpretasi bisnis** (apa artinya angka tersebut bagi TidarMart), bukan hanya tabel!

## Langkah yang Harus Anda Kerjakan
1. **Analisis Inti (`A–E`):**
   - **A (Join + Omzet Kategori × Kota):** Join `transaksi` dengan `produk` dan `pelanggan` menggunakan **`F.broadcast(...)`** pada tabel dimensi. Jelaskan mengapa *broadcast join* dipilih.
   - **B (Tren Omzet Bulanan):** Hitung omzet per `bulan` dan pertumbuhan MoM menggunakan `Window.orderBy("bulan")` + `F.lag()`.
   - **C (Top 5 Produk per Kota):** Gunakan `Window.partitionBy("kota").orderBy(F.desc("omzet"))` dengan `F.dense_rank()`.
   - **D (Running Total & 7-Day Moving Average per Kategori):** Agregasi omzet harian per kategori dulu, lalu `rowsBetween(Window.unboundedPreceding, 0)` dan `rowsBetween(-6, 0)`.
   - **E (Spark SQL vs DataFrame):** Tulis ulang **Analisis C** menggunakan `createOrReplaceTempView` + `spark.sql(...)` (`CTE` + `DENSE_RANK() OVER (PARTITION BY kota ...)`), buktikan hasilnya identik (`exceptAll`), dan bandingkan rencana eksekusi lewat `.explain()`.
2. **Pertanyaan Bisnis Khusus VARIAN 0 (`F, G, H` — Fokus Pembatalan & Logistik):**
   - **F:** Tingkat pembatalan berdasarkan `lama_kirim_hari` dan `metode_pembayaran`, serta kombinasi `(kota, metode_pembayaran)` dengan tingkat pembatalan tertinggi.
   - **G:** Kelompokkan `jarak_km` menjadi bucket (misal `0–30`, `31–60`, `61–90`, `91–120`, `121–150`, `>150` km), hitung tingkat pembatalan per bucket, dan **sajikan dalam grafik** (`matplotlib`/`seaborn`).
   - **H:** Estimasi omzet hilang akibat pembatalan per kota (`flag_batal == 1`) dan identifikasi **3 kota paling merugi**.

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan gambar grafik Tahap 4G** (pembatalan vs bucket `jarak_km`) sebagai file PNG untuk dimasukkan ke Laporan & Slide.
- 📸 **Simpan hasil temuan Top 3 kota paling merugi (4H)** sebagai angka kunci untuk Rekomendasi Bisnis di Tahap 8.
