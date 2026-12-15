[Big Data](https://medium.com/tag/big-data)
[Spark Mllib](https://medium.com/tag/spark-mllib)
[Mongodb](https://medium.com/tag/mongodb)
[Machine Learning](https://medium.com/tag/machine-learning)

# Model Persistence & Integrasi End-to-End: Latih Sekali, Pakai Berkali-kali!

[Sholahuddin Ahmad](https://medium.com/@halohuddin)  
10 min read · Dec 14, 2026

Bayangin kamu udah capek-capek melatih model Machine Learning di laptop yang cuma kuat ngangkat 2 core Celeron tanpa AVX. Pas modelnya udah akurat dan siap dipakai, eh Jupyter Notebook-nya kamu tutup—besoknya pas dibuka lagi, modelnya hilang dan kamu harus `fit()` ulang dari awal!

Press enter or click to view image in full size

Kenalin lagi, aku Huddin mahasiswa Teknologi Informasi yang kerjaannya masih nge-prompt AI kalo hackathon dan tetap setia ngoprek Big Data di Arch Linux.

## Sebenarnya Apa Sih "Model Persistence" Itu?

Di Pertemuan 11 dan 12, kita belajar ngelatih Regresi Linear dan Klasifikasi pakai `Pipeline`. Tapi semua hasil `fit()` itu cuma numpang lewat di memori RAM selama `SparkSession` masih nyala. Begitu `spark.stop()` dipanggil, semuanya lenyap.

**Model Persistence** artinya kita nyimpan objek `PipelineModel` (lengkap dari `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, sampai bobot modelnya) ke dalam folder di disk atau HDFS pakai `.write().overwrite().save()`. Besoknya, meskipun di sesi Spark yang benar-benar baru, kita tinggal panggil `PipelineModel.load()` dan model langsung siap nebak data baru tanpa `fit()` ulang sama sekali!

## Terus, Kenapa Pertemuan 13 Gabungin MongoDB + Spark + Parquet?

Karena di dunia nyata, data nggak muncul tiba-tiba dalam bentuk CSV rapi!
1. **MongoDB (Pertemuan 9)** nyimpan data transaksi mentah yang skemanya fleksibel dari sistem kasir/aplikasi.
2. **Apache Spark & MLlib (Pertemuan 4–12)** narik data itu secara terdistribusi, ngolah fitur, lalu nembakin prediksi pakai model yang udah disimpan.
3. **Parquet (Pertemuan 6)** nyimpan hasil laporan akhir dalam format *columnar* terpartisi biar hemat ruang dan super cepat dibaca ulang.

## Lets Start

Sebelum mulai, pastiin service MongoDB kalian nyala (di laptopku pakai biner Non-AVX di `mongodb.service`), terus buka direktori praktikum:

```bash
# Pindah ke direktori praktikum pertemuan 13 kalian
cd /mnt/alterra/repos/praktikum-big-data/pertemuan-13

# Kemudian nyalain notebooknya (aku pake uv)
uv run jupyter notebook
```

### Inisiasi SparkSession

```python
from spark_init import spark, F
from pyspark.sql.functions import col, count
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml import Pipeline, PipelineModel
from pymongo import MongoClient
import numpy as np
import pandas as pd
import random

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")
print("⚡ SparkSession siap. Versi Spark:", spark.version)
```

Press enter or click to view image in full size

## Masuk ke Materi: Model Persistence

Kita latih dulu model `LogisticRegression` sederhana pakai 1.000 data transaksi, lalu kita simpan ke folder `model_klasifikasi_tersimpan`:

```python
np.random.seed(21)
n = 1000
kategori_list = ["Elektronik", "Fashion", "Makanan"]

data = pd.DataFrame({
    "unit_terjual": np.random.randint(1, 15, size=n),
    "harga_satuan": np.random.choice([25000, 50000, 100000], size=n),
    "kategori": np.random.choice(kategori_list, size=n),
})
data["total_pendapatan"] = data["unit_terjual"] * data["harga_satuan"]
threshold = data["total_pendapatan"].median()
prob_tinggi = 1 / (1 + np.exp(-(data["total_pendapatan"] - threshold) / 100000))
data["label"] = (np.random.rand(n) < prob_tinggi).astype(int)

df = spark.createDataFrame(data)
idx_kategori = StringIndexer(inputCol="kategori", outputCol="kategori_idx")
assembler = VectorAssembler(inputCols=["unit_terjual", "harga_satuan", "kategori_idx"], outputCol="features")
lr = LogisticRegression(featuresCol="features", labelCol="label")
pipeline = Pipeline(stages=[idx_kategori, assembler, lr])

train, test = df.randomSplit([0.8, 0.2], seed=42)
model = pipeline.fit(train)

path_model = "model_klasifikasi_tersimpan"
model.write().overwrite().save(path_model)
print(f"Model berhasil disimpan ke folder '{path_model}'")
```

### Simulasi Sesi Spark Baru & Memuat Model

Biar beneran kebukti nggak nge-cheat, kita matiin `spark.stop()`, nyalain `SparkSession` baru bernama `Pertemuan13-SesiBaru`, lalu langsung load modelnya:

```python
spark.stop()

spark = SparkSession.builder \
    .appName("Pertemuan13-SesiBaru") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")

model_dimuat = PipelineModel.load(path_model)

data_baru = spark.createDataFrame(pd.DataFrame({
    "unit_terjual": [3, 12, 7],
    "harga_satuan": [25000, 100000, 50000],
    "kategori": ["Fashion", "Elektronik", "Makanan"],
}))

prediksi_baru = model_dimuat.transform(data_baru)
prediksi_baru.select("unit_terjual", "harga_satuan", "kategori", "prediction", "probability").show(truncate=False)
```

Tanpa satu baris `fit()` pun di sesi baru, model langsung bisa nebak:
- `12` unit Elektronik Rp 100.000 → `prediction = 1.0` (keyakinan **99.1%**)
- `3` unit Fashion Rp 25.000 → `prediction = 0.0` (keyakinan kelas 0 **97.5%**)

Press enter or click to view image in full size

## Studi Kasus End-to-End: Kopi Nusantara

Sekarang kita gabungin semuanya untuk **Kopi Nusantara**:
1. **Masukin 500 pesanan ke MongoDB** (`kopi_nusantara_p13.pesanan_mingguan`) pakai modul `random` bawaan Python (penting banget! `np.random` menghasilkan tipe numpy yang bikin PyMongo error serialisasi BSON).
2. **Tarik dari MongoDB ke Spark DataFrame** dengan membuang `_id`.
3. **Latih & simpan model Random Forest** (`model_risiko_ulasan`) buat nebak risiko ulasan buruk berdasarkan menu, cabang, qty, dan waktu tunggu.
4. **Load model & prediksi pesanan**: dari 500 pesanan mingguan, terdeteksi **283 pesanan berisiko ulasan buruk (`1.0`)** dan **217 aman (`0.0`)**—Magelang (103 berisiko), Yogyakarta (101 berisiko), Semarang (79 berisiko).
5. **Simpan laporan ke Parquet** terpartisi per `cabang` (`laporan_risiko_pesanan`).

```python
hasil_prediksi.write.mode("overwrite").partitionBy("cabang").parquet("laporan_risiko_pesanan")
```

Plus di Latihan Mandiri, kita juga nyoba langsung MongoDB Aggregation (`$group` + `$avg`) yang nemuin rata-rata waktu tunggu 500 pesanan sebesar **13.06 menit**, lalu memfilter 283 pesanan berisiko tinggi ke folder Parquet `pesanan_berisiko_tinggi`.

## Tugas Mandiri: Deteksi Dini Risiko Pembatalan Transaksi E-Commerce

Di Tugas Mandiri Pertemuan 13 (`tugas.ipynb`), skenarionya pindah ke platform E-Commerce yang pengen mendeteksi transaksi berisiko dibatalkan (`dibatalkan`: 0 atau 1).

### Bagian A & B: Sisip 1.000 Transaksi ke MongoDB & Ekstraksi ke Spark

Kita buat 1.000 dokumen di database `ecommerce_p13` koleksi `transaksi_mentah` dengan `random.seed(130)`. Peluang `dibatalkan` dibuat naik seiring lamanya `estimasi_pengiriman_hari` (1–14 hari). Hasil ekstraksi ke Spark DataFrame menunjukkan komposisi seimbang: **477 transaksi aman (`0`)** dan **523 transaksi dibatalkan (`1`)**.

### Bagian C: Pipeline Random Forest & Simpan Model

Kita rakit `Pipeline` 6 tahap (`StringIndexer` + `OneHotEncoder` + `VectorAssembler` + `RandomForestClassifier` dengan `numTrees=30, seed=99`) dan split 80:20 (`seed=99`):

```python
ev_acc = MulticlassClassificationEvaluator(labelCol="dibatalkan", predictionCol="prediction", metricName="accuracy")
ev_auc = BinaryClassificationEvaluator(labelCol="dibatalkan", metricName="areaUnderROC")

acc = ev_acc.evaluate(pred_test)
auc = ev_auc.evaluate(pred_test)

print(f"Accuracy : {acc:.4f} ({acc*100:.2f}%)")
print(f"AUC-ROC  : {auc:.4f}")

model_batal.write().overwrite().save("model_pembatalan_tersimpan")
```

Output evaluasi di data testing:
- **Accuracy : `0.7961` (`79.61%`)**
- **AUC-ROC  : `0.8620`**

Press enter or click to view image in full size

### Bagian D & E: Simulasi "Minggu Berikutnya" & Laporan Parquet

Kita tutup sesi pelatihan (`spark.stop()`), bikin sesi baru bernama `Tugas13-MingguBerikutnya`, muat `model_pembatalan_tersimpan` dengan `PipelineModel.load()`, lalu prediksi 10 transaksi baru:

```python
model_dimuat = PipelineModel.load("model_pembatalan_tersimpan")
pred_baru = model_dimuat.transform(df_baru)
pred_baru.write.mode("overwrite").partitionBy("kategori").parquet("laporan_risiko_pembatalan")

df_verifikasi = spark.read.parquet("laporan_risiko_pembatalan")
print(f"Verifikasi Parquet — Total baris tersimpan: {df_verifikasi.count()}")
```

Kelihatan jelas dari 10 prediksi baru:
- Estimasi pengiriman cepat (`1–6 hari`) seluruhnya diprediksi aman (`0.0`).
- Estimasi pengiriman lambat (`10–14 hari`) seluruhnya diprediksi berisiko dibatalkan (`1.0`), misalnya 14 hari dengan probabilitas pembatalan **90.16%**!

Hasil akhirnya sukses diverifikasi terbaca ulang sebanyak **10 baris** dari folder Parquet terpartisi `kategori=Elektronik`, `kategori=Fashion`, `kategori=Kesehatan`, `kategori=Makanan`, dan `kategori=Rumah Tangga`.

### Bagian F: Kesimpulan & Rekomendasi

Alur kerja dari MongoDB → Spark ML Pipeline → Model Persistence → Parquet terpartisi membuktikan bahwa seluruh komponen Big Data dari Pertemuan 4 sampai 13 bisa bekerja mulus dalam satu ekosistem. Rekomendasi konkret untuk tim operasional: prioritaskan kurir ekspres atau *fulfillment center* terdekat untuk pesanan dengan estimasi pengiriman di atas 7 hari agar tingkat pembatalan turun drastis.

## Akhirnya Kita Sampai di Akhir Halaman

Model persistence ngebuktiin prinsip kerja cerdas: cukup keluarin tenaga komputasi sekali waktu melatih model, simpan hasilnya, lalu pakai berkali-kali di produksi tanpa buang waktu training ulang.

Kalau ada pertanyaan, langsung aja tulis di kolom komentar. Aku Huddin, ngucapin terima kasih sudah baca sampai akhir. Sampai jumpa kembali minggu depan. I use Arch btw, well 😎🤙

### Referensi
Alifia Revan Prananda, S.Pd., M.Eng. (2026) Pertemuan 13: Model Persistence & Integrasi Big Data Analitik End-to-End

### Source Code
[praktikum-big-data/pertemuan-13 at main · McWooden/praktikum-big-data](https://github.com/McWooden/praktikum-big-data/tree/main/pertemuan-13)
