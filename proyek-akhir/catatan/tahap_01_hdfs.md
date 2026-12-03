# Panduan Tahap 1 — Penyimpanan Terdistribusi & Ingesti (HDFS)

## Tujuan
Menyiapkan struktur direktori di HDFS (`/user/kaky/tidarmart/...`) dan mengunggah seluruh dataset hasil generator ke HDFS agar seluruh pemrosesan batch berikutnya membaca langsung dari `hdfs://localhost:9000/...`.

## Langkah yang Harus Anda Kerjakan
1. Pastikan HDFS sudah menyala (`start-dfs.sh` & cek `jps`).
2. Buat struktur direktori di HDFS:
   - `/user/kaky/tidarmart/raw/transaksi`
   - `/user/kaky/tidarmart/raw/pelanggan`
   - `/user/kaky/tidarmart/raw/produk`
   - `/user/kaky/tidarmart/stream_input`
   - `/user/kaky/tidarmart/curated`
   - `/user/kaky/tidarmart/models`
3. Unggah seluruh berkas dari `data_proyek/` ke direktori HDFS masing-masing menggunakan `hdfs dfs -put -f ...`.
4. Jalankan perintah pengecekan ukuran, jumlah blok, dan faktor replikasi:
   - `hdfs dfs -du -h /user/kaky/tidarmart`
   - `hdfs fsck /user/kaky/tidarmart`
5. Di sel Markdown akhir Tahap 1, jelaskan secara ringkas:
   - Mengapa data mentah (`raw`) dan data bersih (`curated`) harus dipisah direktori?
   - Apa arti `replication = 1` pada VM/mesin *pseudo-distributed* dibanding klaster produksi nyata?

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan output `hdfs dfs -du -h` dan `hdfs fsck`** (untuk bukti **Volume** pada 5V di Laporan & Slide).
- 📝 Catat jika ada kendala HDFS di `catatan_perjalanan.md`.
