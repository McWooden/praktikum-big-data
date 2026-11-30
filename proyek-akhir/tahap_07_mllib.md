# Panduan Tahap 7 — Machine Learning dengan MLlib

> [!IMPORTANT]
> Pastikan `mongodb.service` sudah dimatikan (`sudo systemctl stop mongodb`) agar RAM cukup untuk melatih model di batas `1536m`.

## Tujuan
Membangun **2 dari 3 model** menggunakan `Pipeline` MLlib, mengevaluasi pada *test set* bersih, melakukan 1 eksperimen peningkatan, dan menyimpan `PipelineModel` ke HDFS.

## Pilihan Model Kita
1. **Model 1 — Klasifikasi Pembatalan Pesanan (Wajib untuk integrasi Tahap 8):**
   - Filter keluar status `Dikembalikan` (~3%) agar target biner bersih (`Dibatalkan=1`, `Selesai=0`).
   - Fitur minimal: `metode_pembayaran`, `kota`, `diskon_persen`, `jarak_km`, `berat_kg`, `lama_kirim_hari`, `qty`.
   - Tangani *class imbalance* (~20% batal) dengan **`weightCol`** (bobot berbanding terbalik dengan frekuensi kelas).
   - Bandingkan `LogisticRegression` vs `RandomForestClassifier` (**maksimal `numTrees=50, maxDepth=8`**).
   - Laporkan **AUC, Accuracy, F1, Confusion Matrix**, dan jelaskan mengapa Accuracy saja menyesatkan.
2. **Model 2 — Regresi `lama_kirim_hari` (Dipilih karena relevan dengan VARIAN 0 Logistik):**
   - *(Beri komentar bahwa tersedia opsi lain yaitu Model 3 K-Means Segmentasi Pelanggan, namun Model 2 dipilih agar selaras dengan fokus logistik Varian 0).*
   - Prediksi `lama_kirim_hari` dari `jarak_km`, `berat_kg`, `kota`, `metode_pembayaran`, `qty` (bebas *data leakage*).
   - Bandingkan `LinearRegression` vs `RandomForestRegressor` (maks `numTrees=50, maxDepth=8`), laporkan **RMSE & R²**.
3. **Eksperimen Peningkatan (Minimal 1):**
   - Contoh: tambah fitur interaksi (`flag_cod`, `rasio_jarak_berat`) atau tuning parameter pada Model 1, lalu sajikan tabel perbandingan metrik sebelum vs sesudah.
4. **Simpan & Muat Ulang dari HDFS:**
   - Simpan `PipelineModel` ke `hdfs://localhost:9000/user/kaky/tidarmart/models/...`.
   - Muat kembali dengan `PipelineModel.load(...)` dan buktikan hasil prediksinya identik.

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan tabel metrik Model 1, Model 2, dan hasil Eksperimen Peningkatan** untuk Laporan & Slide.
