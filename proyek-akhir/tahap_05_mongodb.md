# Panduan Tahap 5 — Penyimpanan NoSQL (MongoDB)

## Persiapan Mesin (Wajib Sebelum Mulai)
Nyalakan MongoDB Non-AVX di terminal:
```bash
sudo systemctl start mongodb
mongosh --eval "db.runCommand({ ping: 1 })"
```

## Tujuan
Menyimpan data semi-terstruktur (`pelanggan.json`, `produk.json`) dan ringkasan **Profil Pelanggan 360** hasil Spark ke MongoDB (`tidarmart`), serta menguji indeks dan operasi kueri NoSQL.

## Langkah yang Harus Anda Kerjakan
1. **Muat `pelanggan.json` & `produk.json` ke MongoDB:**
   - Database: `tidarmart`, koleksi: `pelanggan` dan `produk`.
   - Jelaskan mengapa `produk.json` (atribut bervariasi per kategori & `tags`) cocok disimpan sebagai dokumen NoSQL.
   - Pastikan tipe data Python murni (`int`, `float`, `str`, `list`), bukan tipe NumPy!
2. **Buat & Simpan "Profil Pelanggan 360" (Batching 5.000):**
   - Hitung di Spark: `jumlah_pesanan`, `total_belanja`, `tingkat_pembatalan`, `kategori_favorit` per `pelanggan_id`.
   - **Aturan Wajib:** Jangan panggil `.collect()` / `.toPandas()` sekaligus (>10.000 baris)! Gunakan **`df_profil.toLocalIterator()`** dan lakukan `insert_many` setiap terkumpul **5.000 dokumen** ke koleksi `profil_pelanggan`.
3. **Indeks & `explain()`:**
   - Ukur waktu/rencana eksekusi (`explain("executionStats")`) query `pelanggan_id` **sebelum** membuat indeks.
   - Buat indeks pada `pelanggan_id` (`create_index("pelanggan_id")`) lalu jalankan `explain("executionStats")` lagi dan bandingkan (`COLLSCAN` vs `IXSCAN`).
4. **Minimal 5 Operasi MongoDB:**
   - Query operator (`$gt`, `$in`).
   - Query pada field array (`tags`).
   - Query pada field yang tidak selalu ada (`$exists`).
   - `update_one` pada satu dokumen.
   - Satu *aggregation pipeline* (`$match` → `$group` → `$sort`).
5. **Refleksi Arsitektur:** Jawab di Markdown: kapan data sebaiknya tetap di Parquet/HDFS dan kapan sebaiknya di MongoDB (minimal 2 skenario).

## Setelah Selesai Tahap 5 (PENTING)
Matikan MongoDB sebelum masuk Tahap 7 agar RAM lega:
```bash
sudo systemctl stop mongodb
```

## Pengingat Dokumentasi & Screenshot
- 📸 **Simpan hasil perbandingan `explain()` (tanpa indeks vs dengan indeks)** untuk Laporan & bukti **Variety**.
