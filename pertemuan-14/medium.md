[Machine Learning](https://medium.com/tag/machine-learning)
[Spark Mllib](https://medium.com/tag/spark-mllib)
[K Means](https://medium.com/tag/k-means)
[Clustering](https://medium.com/tag/clustering)

# Unsupervised Learning & K-Means: Saat Komputer Disuruh Mengelompokkan Sendiri Tanpa Kunci Jawaban!

[Sholahuddin Ahmad](https://medium.com/@halohuddin)  
9 min read · Dec 14, 2026

Di Pertemuan 11 sampai 13 kemarin, kita selalu ngajarin komputer pakai **kunci jawaban** (`label`). Ada pendapatan rupiahnya, ada label `0` atau `1` buat transaksi tinggi atau pembatalan. Itu namanya *Supervised Learning*.

Tapi gimana kalau kita punya 600 data pelanggan atau 60 daftar menu, terus bos nanya: *"Huddin, tolong dong kelompokin pelanggan kita ada tipe apa aja, aku juga nggak tahu ada berapa kelompok!"*—nah, di sinilah kita masuk ke **Unsupervised Learning** pakai **K-Means Clustering**!

Press enter or click to view image in full size

Kenalin lagi, aku Huddin mahasiswa Teknologi Informasi yang kerjaannya masih nge-prompt AI kalo hackathon dan tetap ngoprek Big Data di Arch Linux.

## Bedanya Supervised vs Unsupervised Learning

Simpelnya begini:
- **Supervised (Pertemuan 11–12)**: Ada guru dan kunci jawabannya (`labelCol`). Komputer belajar nyocokin fitur ke jawaban.
- **Unsupervised (Pertemuan 14)**: Nggak ada label sama sekali! Komputer disuruh nyari pola kemiripan sendiri dan ngumpulin data yang mirip ke dalam beberapa kelompok (**klaster**).

## Kenapa K-Means Wajib Pakai `StandardScaler`?

Bayangin kita mau ngelompokin pelanggan berdasarkan dua kolom:
- `frekuensi_transaksi`: `1` sampai `25` kali sebulan
- `rata_rata_nilai`: `Rp 50.000` sampai `Rp 500.000`

Karena K-Means ngitung **jarak Euclidean** antar titik, selisih `Rp 50.000` bakal jauh lebih raksasa dibanding selisih `5 kali belanja`. Akibatnya, komputer bakal cuma ngeliat rupiah dan nyuekin frekuensi belanjanya!

Makanya kita panggil **`StandardScaler`** (`withMean=True, withStd=True`) biar semua fitur disetarain punya rata-rata `0` dan standar deviasi `1`. Adil!

## Lets Start

Seperti biasa kita masuk ke folder praktikum pertemuan terakhir materi kita:

```bash
# Pindah ke direktori praktikum pertemuan 14 kalian
cd /mnt/alterra/repos/praktikum-big-data/pertemuan-14

# Kemudian nyalain notebooknya (aku pake uv)
uv run jupyter notebook
```

### Inisiasi SparkSession

```python
from spark_init import spark, F
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")
print("⚡ SparkSession siap. Versi Spark:", spark.version)
```

Press enter or click to view image in full size

## Masuk ke Materi: Segmentasi Pelanggan E-Commerce

Kita bikin simulasi 600 pelanggan (`np.random.seed(14)`) yang secara alami punya 3 kebiasaan belanja berbeda (sering & hemat, jarang & boros, serta reguler).

### 1. VectorAssembler & StandardScaler

```python
assembler = VectorAssembler(
    inputCols=["frekuensi_transaksi", "rata_rata_nilai"],
    outputCol="features_mentah"
)
df_assembled = assembler.transform(df)

scaler = StandardScaler(inputCol="features_mentah", outputCol="features", withStd=True, withMean=True)
scaler_model = scaler.fit(df_assembled)
df_scaled = scaler_model.transform(df_assembled)

df_scaled.select("frekuensi_transaksi", "rata_rata_nilai", "features_mentah", "features").show(5, truncate=False)
```

### 2. Menentukan Jumlah Klaster (`k`) Pakai Elbow Method

Karena nggak ada label, kita cari jumlah klaster `k` terbaik pakai **Elbow Method** dari `k=2` sampai `k=7`:

```python
hasil_wssse = []
for k in range(2, 8):
    kmeans_coba = KMeans(featuresCol="features", k=k, seed=42)
    model_coba = kmeans_coba.fit(df_scaled)
    wssse = model_coba.summary.trainingCost
    hasil_wssse.append((k, wssse))
    print(f"k={k}  ->  WSSSE = {wssse:.2f}")
```

Output WSSSE:
- `k=2` → `277.39`
- `k=3` → `71.04` *(turun drastis, lalu melandai!)*
- `k=4` → `61.38`
- `k=5` → `47.80`
- `k=6` → `30.91`
- `k=7` → `28.70`

Titik sikunya kelihatan jelas banget di **`k=3`**!

Press enter or click to view image in full size

### 3. Melatih K-Means Final (`k=3`), Silhouette Score, & Interpretasi

```python
kmeans = KMeans(featuresCol="features", k=3, seed=42)
model = kmeans.fit(df_scaled)
predictions = model.transform(df_scaled)

evaluator = ClusteringEvaluator(featuresCol="features")
silhouette = evaluator.evaluate(predictions)
print(f"Silhouette Score (k=3): {silhouette:.4f}")

ringkasan_klaster = predictions.groupBy("prediction").avg("frekuensi_transaksi", "rata_rata_nilai") \
    .withColumnRenamed("avg(frekuensi_transaksi)", "rata2_frekuensi") \
    .withColumnRenamed("avg(rata_rata_nilai)", "rata2_nilai_transaksi") \
    .orderBy("prediction")
ringkasan_klaster.show()
```

Hasilnya mantap banget:
- **Silhouette Score (`k=3`)**: **`0.8882`** (sangat mendekati `1.0`, artinya tiap klaster terpisah rapi!)
- **Klaster 0** (`200` pelanggan): rata-rata `2.95` kali/bulan, nilai **Rp 494.192** → *Pembeli Sesekali Bernilai Tinggi*
- **Klaster 1** (`187` pelanggan): rata-rata `19.82` kali/bulan, nilai **Rp 49.167** → *Pelanggan Setia Hemat*
- **Klaster 2** (`213` pelanggan): rata-rata `10.24` kali/bulan, nilai **Rp 145.365** → *Pelanggan Reguler*

Di Latihan Mandiri juga kebukti:
1. Tanpa `StandardScaler` (`features_mentah`), komposisi klaster berubah jadi `200 / 200 / 200` karena ketarik skala nominal rupiah.
2. Dibanding `k=2` (Silhouette `0.8499`), **`k=3` (`0.8882`)** jauh lebih optimal.
3. Simpan model scaler & K-Means ke disk biar bisa dipakai ulang di sesi berikutnya.

Press enter or click to view image in full size

## Tugas Mandiri: Segmentasi Menu Kopi Nusantara

Buat menutup semester dengan manis, di Tugas Mandiri Pertemuan 14 (`tugas.ipynb`) **Kopi Nusantara** pengen mengelompokkan **60 menu** di katalog mereka berdasarkan `harga` dan `rata_rata_pesanan_harian` untuk menyusun strategi *bundling* promo!

### Menyiapkan Dataset (`tugas14_menu.csv`) & Feature Scaling (Bagian A)

Dataset dibuat dengan `np.random.seed(140)` sebanyak 60 menu, lalu di-assemble dan di-scale pakai `StandardScaler`:

```python
assembler_t14 = VectorAssembler(
    inputCols=["harga", "rata_rata_pesanan_harian"],
    outputCol="features_mentah"
)
df_assembled = assembler_t14.transform(df_menu)

scaler_t14 = StandardScaler(inputCol="features_mentah", outputCol="features", withStd=True, withMean=True)
scaler_model_t14 = scaler_t14.fit(df_assembled)
df_scaled = scaler_model_t14.transform(df_assembled)
```

### Bagian B & C: Elbow Method (`k=2..6`) & Model Final

```python
for k in range(2, 7):
    km = KMeans(featuresCol="features", k=k, seed=42)
    m = km.fit(df_scaled)
    print(f"k={k}  ->  WSSSE = {m.summary.trainingCost:.2f}")
```

Output WSSSE:
- `k=2` → `38.56`
- `k=3` → `12.68`
- `k=4` → `9.63`
- `k=5` → `7.48`
- `k=6` → `7.01`

Dari grafik siku (*elbow*), **`k=3`** adalah pilihan paling pas! Setelah dilatih ulang dengan `k=3`, diperoleh **Silhouette Score = `0.8219`**.

Press enter or click to view image in full size

### Bagian D & E: Interpretasi Bisnis & Visualisasi Scatter Plot

Saat dihitung rata-rata skala aslinya:

```python
ringkasan_menu = pred_final.groupBy("prediction").agg(
    F.count("menu_id").alias("jumlah_menu"),
    F.avg("harga").alias("rata2_harga"),
    F.avg("rata_rata_pesanan_harian").alias("rata2_pesanan_harian")
).orderBy("prediction")
ringkasan_menu.show()
```

Ketemu 3 segmen menu yang jelas banget:
- **Klaster 0 — Menu Premium Eksklusif (`19` menu)**: rata-rata harga **Rp 44.732**, dipesan **8,7 porsi/hari**.
- **Klaster 1 — Menu Reguler Seimbang (`21` menu)**: rata-rata harga **Rp 28.186**, dipesan **22,0 porsi/hari**.
- **Klaster 2 — Menu Andalan Terjangkau (`20` menu)**: rata-rata harga **Rp 17.895**, dipesan **47,8 porsi/hari**.

Visualisasi scatter plot-nya langsung nunjukin tiga pulau menu yang terpisah bersih tanpa tumpang tindih!

Press enter or click to view image in full size

### Bagian F: Rekomendasi Paket Bundling Promo

Ide bundling paling masuk akal buat Kopi Nusantara adalah **"Paket Kenyang Hemat Kopi Nusantara"**: pasangkan satu item dari **Klaster 2 (Menu Andalan Terjangkau)** yang rame pembeli (~47,8 porsi/hari) dengan satu item dari **Klaster 0 (Menu Premium Eksklusif)** yang marginnya tinggi tapi jarang dipesan (~8,7 porsi/hari), lalu kasih harga paket sekitar **Rp 53.000** (diskon ~15% dari total harga satuan). Menu populer jadi penarik trafik, sedangkan menu premium jadi terdongkrak penjualannya!

Dan terakhir, kita tutup sesi tugas mandiri:

```python
spark.stop()
print("SparkSession Tugas Mandiri 14 berhasil ditutup.")
```

## Akhirnya Kita Sampai di Akhir Halaman

Selesai sudah perjalanan praktikum Big Data kita sampai Pertemuan 14! Dari ngolah DataFrame, HDFS/Parquet, MongoDB, Structured Streaming, Regresi, Klasifikasi & Pipeline, Model Persistence, sampai Unsupervised Clustering pakai K-Means—semuanya tuntas di atas Arch Linux!

Kalau ada pertanyaan, langsung aja tulis di kolom komentar. Aku Huddin, ngucapin terima kasih sudah baca sampai akhir. Sampai jumpa di artikel berikutnya. I use Arch btw, well 😎🤙

### Referensi
Alifia Revan Prananda, S.Pd., M.Eng. (2026) Pertemuan 14: Unsupervised Learning: Segmentasi Pelanggan dengan K-Means Clustering

### Source Code
[praktikum-big-data/pertemuan-14 at main · McWooden/praktikum-big-data](https://github.com/McWooden/praktikum-big-data/tree/main/pertemuan-14)
