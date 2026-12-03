# Panduan Tahap 2 — Profiling Kualitas Data (*Veracity*) & *Variety*

## Tujuan
Menemukan seluruh masalah kualitas data (*veracity*) pada transaksi serta membuktikan keragaman struktur (*variety*) pada `pelanggan.json` dan `produk.json` sebelum dibersihkan.

## Aturan Wajib di Tahap Ini
- ✅ Baca semua data dari `hdfs://localhost:9000/user/kaky/tidarmart/raw/...`.
- ✅ Gunakan **skema eksplisit `StructType`** untuk CSV transaksi, `pelanggan.json`, dan `produk.json` (jelaskan *trade-off* terhadap `inferSchema` yang membaca data 2×).
- ❌ **DILARANG** memanggil `.toPandas()` / `.collect()` pada > 10.000 baris.

## Langkah yang Harus Anda Kerjakan
1. **Profil Transaksi (Sebelum Pembersihan):**
   - Hitung total baris dan jumlah `order_id` unik (untuk melihat duplikat).
   - Hitung persentase nilai kosong (`null` / `NaN`) per kolom.
   - Hitung jumlah `harga_satuan` negatif (`<= 0`).
   - **Deteksi Outlier `qty` (Keputusan Khusus: Kuantil + IQR):**
     Gunakan `df.approxQuantile("qty", [0.25, 0.5, 0.75, 0.99, 0.999], 0.001)`, hitung `IQR = Q3 - Q1` dan batas atas `Q3 + 1.5 * IQR` untuk membuktikan `qty = 999` adalah outlier ekstrem. *(Berikan komentar penjelas bahwa ini keputusan khusus statistik non-parametrik).*
   - Tampilkan variasi penulisan `kota` (misal `groupBy("kota").count()`) untuk melihat inkonsistensi huruf besar/kecil.
   - Sajikan semua temuan di atas dalam **1 tabel ringkasan "Sebelum Pembersihan"**.
2. **Profil Pelanggan & Produk (*Variety*):**
   - Tunjukkan persentase keberadaan atribut khusus kategori (`garansi_bulan`, `voltase`, `ukuran`, `bahan`, `kadaluarsa_hari`, `penerbit`) per `kategori` di `produk.json`.
   - Tunjukkan bagaimana field `tags` (array opsional) diperlakukan (misalnya tetap `ArrayType(StringType())` dan demo `F.explode("tags")`).

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan tabel ringkasan "Sebelum Pembersihan"** dan **tabel variasi atribut produk** (untuk bukti **Veracity** & **Variety** di Laporan & Slide).
