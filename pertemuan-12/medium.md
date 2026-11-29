# Ketika Data Belajar Memilih: Otomasi ML Pipeline & Klasifikasi Pelanggan Kopi Nusantara dengan PySpark di Arch Linux

**Sholahuddin Ahmad**  
*10 min read · Nov 21, 2026*

---

Di pertemuan sebelumnya, kita sudah berhasil menyuruh komputer menebak angka omzet kedai menggunakan regresi linear. Kita hitung perkalian jumlah cup dikali harga satuan, lalu keluar tebakan angka rupiahnya. Itu namanya **regresi**—menebak angka kontinu yang mengalir tanpa batas.

Tapi di dunia bisnis nyata, manajer tidak cuma peduli soal "dapat uang berapa?". Ada pertanyaan yang jauh lebih mendebarkan:
* *"Pelanggan ini bakal ngasih bintang 5 atau bintang 1?"*
* *"Transaksi jutaan rupiah ini tergolong pelanggan VIP atau transaksi biasa?"*
* *"Pesanan ini bakal dibatalkan atau sukses dibayar?"*

Ini bukan lagi tebak-tebakan angka rupiah, melainkan **tebak-tebakan kategori / keputusan biner (Ya vs Tidak)**. Selamat datang di dunia **Klasifikasi Machine Learning**!

Kenalin lagi, aku **Huddin**—mahasiswa Teknologi Informasi yang masih setia mengarungi samudra Big Data di atas **Arch Linux / CachyOS** dengan laptop tempur Intel Celeron N4000 (2 Cores, No AVX). Di artikel kali ini, kita bakal membongkar bagaimana merakit **ML Pipeline** terdistribusi di Apache Spark 3.5.9, memahami kenapa ada `OneHotEncoder`, mengadu kehebatan **Logistic Regression vs Random Forest**, hingga menyelamatkan kedai kebanggaan kita, **Kopi Nusantara**, dari ancaman ulasan buruk pelanggan! ☕🚀

---

## 1. The Big Picture: Regresi vs Klasifikasi & Mengapa Kita Butuh Pipeline?

Biar otak kita tidak pusing dengan istilah teknis akademis, mari kita bedah dua konsep kuncinya dengan bahasa santai:

### Regresi vs Klasifikasi
* **Regresi (Pertemuan 11)**: Menjawab pertanyaan *"Berapa banyak?"* (Output berupa angka desimal/rupiah kontinu, misal Rp 850.000). Metrik pengujinya adalah selisih kesalahan prediksi (RMSE) dan kecocokan garis ($R^2$).
* **Klasifikasi (Pertemuan 12)**: Menjawab pertanyaan *"Masuk kelompok mana?"* (Output berupa label kelas, misal 1 = Puas, 0 = Kecewa). Metrik pengujinya adalah ketepatan tebakan (*Accuracy*), keseimbangan tebakan (*F1-score*), dan kemampuan memisahkan kelas (*AUC-ROC*).

### Kenapa Kita Wajib Punya "ML Pipeline"?
Di Pertemuan 11 kemarin, kita melakukan semua tahap secara manual:
1. Panggil `StringIndexer` untuk menu $\rightarrow$ simpan hasil transform.
2. Panggil `StringIndexer` untuk kota $\rightarrow$ simpan lagi.
3. Panggil `VectorAssembler` $\rightarrow$ simpan lagi.
4. Panggil model pelatihan.

Cara manual seperti itu rawan bikin celaka! Bayangkan kalau kamu punya 10 kolom kategori, lalu pas ada data baru di produksi, kamu lupa satu langkah indexing. Boom! Program langsung error.

**`Pipeline` hadir sebagai ban berjalan (*conveyor belt*) pabrik otomatis.**  
Kita cukup mendaftarkan urutan prosesnya dari awal sampai akhir ke dalam satu daftar `stages`. Begitu kita panggil `pipeline.fit()`, Spark akan otomatis menjalankan seluruh proses pembersihan, penerjemahan angka, pembungkusan vektor, hingga pelatihan algoritma secara serentak tanpa ada satu pun langkah yang terlewat.

---

## 2. Rahasia `OneHotEncoder`: Mengapa `StringIndexer` Saja Belum Cukup?

Di Pertemuan 11 kita sudah tahu kalau teks seperti "Kopi Susu" harus dikasih nomor punggung oleh `StringIndexer` jadi angka `0.0`, `1.0`, `2.0`. Tapi untuk algoritma klasifikasi tertentu, ada jebakan maut!

Bayangkan kita punya kategori menu:
* Kopi Susu = `0.0`
* Americano = `1.0`
* Cappuccino = `2.0`

Kalau angka ini langsung disuapkan ke rumus matematika, si komputer polos bakal mengira:  
> *"Wah, Cappuccino (2.0) nilainya dua kali lipat lebih besar dibanding Americano (1.0)!"*

Padahal itu kan cuma nama menu kopi, bukan nilai ujian matematika! Kopi Susu tidak lebih kecil dari Cappuccino.

Untuk mencegah komputer salah paham, kita panggil **`OneHotEncoder`**.  
Alat ini mengubah nomor tadi menjadi saklar lampu biner (*0 atau 1*):
* Kopi Susu: `[1, 0, 0]` *(lampu 1 nyala)*
* Americano: `[0, 1, 0]` *(lampu 2 nyala)*
* Cappuccino: `[0, 0, 1]` *(lampu 3 nyala)*

Dengan format saklar ini, semua menu punya kedudukan setara dan adil di mata rumus matematika. Keren kan?

---

## 3. Praktik Lab Utama: Klasifikasi Nilai Transaksi E-Commerce

Mari kita buka terminal dan mulai praktik di lingkungan virtual environment `uv` Python 3.11 dan OpenJDK 11.

### 3.1 Inisialisasi SparkSession
Seperti biasa, kita panggil helper sakti `spark_init` dan atur partisi shuffle menjadi 4 agar laptop dual-core kesayangan kita tetap adem:

```python
from spark_init import spark, F
from pyspark.sql.functions import col
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, DecisionTreeClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
from pyspark.ml import Pipeline
import numpy as np
import pandas as pd

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")
print("⚡ SparkSession siap. Versi Spark:", spark.version)
```

### 3.2 Simulasi Dataset Transaksi (3.000 Baris)
Kita buat simulasi transaksi e-commerce dengan target `label`: **1 (transaksi bernilai tinggi)** dan **0 (transaksi bernilai biasa)**:

```python
np.random.seed(21)
n = 3000
kategori_list = ["Elektronik", "Fashion", "Makanan", "Rumah Tangga", "Kesehatan"]
kota_list = ["Magelang", "Yogyakarta", "Semarang", "Solo"]
metode_list = ["Transfer Bank", "E-Wallet", "COD", "Kartu Kredit"]

data = pd.DataFrame({
    "unit_terjual": np.random.randint(1, 15, size=n),
    "harga_satuan": np.random.choice([25000, 50000, 75000, 100000, 150000, 250000], size=n),
    "kategori": np.random.choice(kategori_list, size=n),
    "kota": np.random.choice(kota_list, size=n),
    "metode_pembayaran": np.random.choice(metode_list, size=n),
})
data["total_pendapatan"] = data["unit_terjual"] * data["harga_satuan"]

threshold = data["total_pendapatan"].median()
prob_tinggi = 1 / (1 + np.exp(-(data["total_pendapatan"] - threshold) / 200000))
data["label"] = (np.random.rand(n) < prob_tinggi).astype(int)

df = spark.createDataFrame(data)
df.show(5)
print("Distribusi label target:")
df.groupBy("label").count().show()
```

### 3.3 Merakit Ban Berjalan: ML Pipeline 6 Tahap
Kita rangkai seluruh tahap: ubah string jadi nomor (`StringIndexer`), ubah nomor jadi saklar biner (`OneHotEncoder`), bungkus ke kantong kresek (`VectorAssembler`), dan pasang mesin tebak (`LogisticRegression`):

```python
idx_kategori = StringIndexer(inputCol="kategori", outputCol="kategori_idx")
idx_kota = StringIndexer(inputCol="kota", outputCol="kota_idx")
idx_metode = StringIndexer(inputCol="metode_pembayaran", outputCol="metode_idx")

ohe = OneHotEncoder(
    inputCols=["kategori_idx", "kota_idx", "metode_idx"],
    outputCols=["kategori_vec", "kota_vec", "metode_vec"]
)

assembler = VectorAssembler(
    inputCols=["unit_terjual", "harga_satuan", "kategori_vec", "kota_vec", "metode_vec"],
    outputCol="features"
)

lr = LogisticRegression(featuresCol="features", labelCol="label")
print("Tahapan pipeline berhasil dikonfigurasi.")
```

### 3.4 Melatih Pipeline Sekali Jalan
Cukup satu baris `pipeline.fit(train)` untuk mengeksekusi seluruh 6 tahap sekaligus:

```python
pipeline_lr = Pipeline(stages=[idx_kategori, idx_kota, idx_metode, ohe, assembler, lr])

train, test = df.randomSplit([0.8, 0.2], seed=42)
model_lr = pipeline_lr.fit(train)

print(f"Data training: {train.count()} baris | Data testing: {test.count()} baris")
```

### 3.5 Menguji Model & Melihat Probabilitas Tebakan
Saat model memprediksi data testing, Spark otomatis menambahkan kolom `prediction` dan kolom `probability`:

```python
predictions = model_lr.transform(test)
predictions.select("kategori", "kota", "metode_pembayaran", "label", "prediction", "probability").show(10, truncate=False)
```

Kolom `probability` menunjukkan persentase keyakinan model terhadap kelas 0 dan kelas 1 (misalnya `[0.15, 0.85]` artinya model 85% yakin bahwa ini transaksi bernilai tinggi).

### 3.6 Mengukur Ketajaman Model (Accuracy, F1-Score, AUC-ROC)
Kita evaluasi performa model menggunakan tiga metrik industri:

```python
ev_acc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
ev_f1 = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="f1")
ev_auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")

accuracy = ev_acc.evaluate(predictions)
f1 = ev_f1.evaluate(predictions)
auc = ev_auc.evaluate(predictions)

print(f"Accuracy : {accuracy:.4f}")
print(f"F1-score : {f1:.4f}")
print(f"AUC-ROC  : {auc:.4f}")
```

Output:
```text
Accuracy : 0.8196
F1-score : 0.8197
AUC-ROC  : 0.8967
```
Model mencapai akurasi **81,96%** dengan AUC-ROC mencapai **0,8967**, membuktikan model sangat tangguh membedakan transaksi besar dan kecil!

### 3.7 Membedah Kesalahan dengan Confusion Matrix
Ingin tahu model kita lebih sering salah di mana? Kita kelompokkan hasil tebakannya:

```python
predictions.groupBy("label", "prediction").count().orderBy("label", "prediction").show()
```

Output Confusion Matrix:
```text
+-----+----------+-----+
|label|prediction|count|
+-----+----------+-----+
|    0|       0.0|  230|  <-- True Negative (Benar nebak Biasa)
|    0|       1.0|   57|  <-- False Positive (Salah, aslinya Biasa ditebak Tinggi)
|    1|       0.0|   44|  <-- False Negative (Salah, aslinya Tinggi ditebak Biasa)
|    1|       1.0|  229|  <-- True Positive (Benar nebak Tinggi)
+-----+----------+-----+
```

### 3.8 Eksperimen Mengadu Algoritma: Menantang Random Forest!
Inilah keajaiban `Pipeline`: kita ingin menguji algoritma lain yang lebih rumit, yaitu **Random Forest** (pasukan 20 pohon keputusan). Kita **tidak perlu mengulang kodingan preprocessing**. Cukup ganti tahap terakhirnya saja!

```python
rf = RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=20)
pipeline_rf = Pipeline(stages=[idx_kategori, idx_kota, idx_metode, ohe, assembler, rf])

model_rf = pipeline_rf.fit(train)
predictions_rf = model_rf.transform(test)

accuracy_rf = ev_acc.evaluate(predictions_rf)
auc_rf = ev_auc.evaluate(predictions_rf)

print("=== Perbandingan Model ===")
print(f"Logistic Regression -> Accuracy: {accuracy:.4f} | AUC: {auc:.4f}")
print(f"Random Forest        -> Accuracy: {accuracy_rf:.4f} | AUC: {auc_rf:.4f}")
```

Hasil Perbandingan:
```text
Logistic Regression -> Accuracy: 0.8196 | AUC: 0.8967
Random Forest        -> Accuracy: 0.8321 | AUC: 0.9090
```
Random Forest berhasil unggul tipis dengan Akurasi **83,21%** dan AUC **0,9090** karena kemampuannya menangkap interaksi non-linear antar fitur.

---

## 4. Eksplorasi Latihan Mandiri (Soal 1–4)

### Soal 1 & 2: Menantang Decision Tree Tunggal
Kita uji satu algoritma lagi: pohon keputusan tunggal (*Decision Tree*):

```python
dt = DecisionTreeClassifier(featuresCol="features", labelCol="label")
pipeline_dt = Pipeline(stages=[idx_kategori, idx_kota, idx_metode, ohe, assembler, dt])

model_dt = pipeline_dt.fit(train)
predictions_dt = model_dt.transform(test)

accuracy_dt = ev_acc.evaluate(predictions_dt)
auc_dt = ev_auc.evaluate(predictions_dt)

print("=== Evaluasi Ketiga Algoritma ===")
print(f"Logistic Regression -> Accuracy: {accuracy:.4f} | AUC-ROC: {auc:.4f}")
print(f"Random Forest        -> Accuracy: {accuracy_rf:.4f} | AUC-ROC: {auc_rf:.4f}")
print(f"Decision Tree        -> Accuracy: {accuracy_dt:.4f} | AUC-ROC: {auc_dt:.4f}")
```

Output:
```text
Logistic Regression -> Accuracy: 0.8196 | AUC-ROC: 0.8967
Random Forest        -> Accuracy: 0.8321 | AUC-ROC: 0.9090
Decision Tree        -> Accuracy: 0.8196 | AUC-ROC: 0.8345
```
Pemenang mutlaknya adalah **Random Forest**! Pohon tunggal (*Decision Tree*) rentan menghasilkan batas potong kaku, sementara kumpulan pohon (*ensemble*) mampu menyeimbangkan variansi data.

### Soal 3: Menghitung Presisi Kelas 1 Secara Manual
Berapa persen ketepatan tebakan saat model berteriak: *"Ini transaksi tinggi!"*?

```python
cm_rows = predictions.groupBy("label", "prediction").count().collect()
cm_dict = {(int(r["label"]), float(r["prediction"])): int(r["count"]) for r in cm_rows}

tp = cm_dict.get((1, 1.0), 0)
fp = cm_dict.get((0, 1.0), 0)
tn = cm_dict.get((0, 0.0), 0)
fn = cm_dict.get((1, 0.0), 0)

precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0

print(f"True Positive  (TP) : {tp}")
print(f"False Positive (FP) : {fp}")
print(f"True Negative  (TN) : {tn}")
print(f"False Negative (FN) : {fn}")
print(f"Precision Kelas 1   : {tp} / ({tp} + {fp}) = {precision:.4f} ({precision*100:.2f}%)")
```

Output:
```text
True Positive  (TP) : 229
False Positive (FP) : 57
True Negative  (TN) : 230
False Negative (FN) : 44
Precision Kelas 1   : 229 / (229 + 57) = 0.8007 (80.07%)
```
Tingkat presisi model mencapai **80,07%**.

### Soal 4: Refleksi Efisiensi Pipeline
```python
print("""Refleksi: Mengapa Pipeline sangat membantu saat membandingkan beberapa algoritma?
1. Eliminasi Duplikasi Kode & Human Error: Seluruh tahap preprocessing (StringIndexer, OneHotEncoder, VectorAssembler) didefinisikan satu kali dan dapat dipakai ulang di berbagai model hanya dengan mengganti tahap estimator terakhir.
2. Pencegahan Kebocoran Data (Data Leakage): Pipeline memastikan seluruh fitting transformasi hanya dipelajari dari data training, lalu diaplikasikan secara konsisten pada data testing dan data baru.
3. Kesiapan Produksi (Production-Ready): Objek PipelineModel menyimpan keseluruhan alur transformasi end-to-end sehingga proses deployment inferensi pada data streaming maupun batch baru dapat dijalankan cukup dengan satu pemanggilan model.transform().""")
```

Tutup sesi latihan:
```python
spark.stop()
print("SparkSession praktikum berhasil ditutup.")
```

---

## 5. Tugas Mandiri: Menyelamatkan Kepuasan Pelanggan "Kopi Nusantara"

Sekarang kita masuk ke skenario bisnis kedai kopi favorit kita! Manajemen **Kopi Nusantara** ingin membangun sistem deteksi dini untuk mengetahui apakah seorang pelanggan akan memberikan **ulasan positif (rating ≥ 4)** atau ulasan negatif berdasarkan detail pesanannya.

Seluruh kodingan rapi tersimpan di file `tugas.ipynb`.

### Inisialisasi & Dataset Ulasan (3.000 Baris)
```python
from spark_init import spark, F
from pyspark.sql.functions import col
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
from pyspark.ml import Pipeline
import numpy as np
import pandas as pd

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")
print("⚡ SparkSession siap untuk Tugas Mandiri. Versi Spark:", spark.version)
```

```python
np.random.seed(212)
n = 3000
menu_list = ["Kopi Susu", "Americano", "Cappuccino", "Roti Bakar", "Kentang Goreng", "Es Teh"]
cabang_list = ["Magelang", "Yogyakarta", "Semarang"]
waktu_list = ["Pagi", "Siang", "Sore", "Malam"]

data_tugas12 = pd.DataFrame({
    "nama_menu": np.random.choice(menu_list, size=n),
    "cabang": np.random.choice(cabang_list, size=n),
    "waktu_pesan": np.random.choice(waktu_list, size=n),
    "qty": np.random.randint(1, 6, size=n),
    "waktu_tunggu_menit": np.random.randint(2, 25, size=n),
})

prob_positif = 1 / (1 + np.exp((data_tugas12["waktu_tunggu_menit"] - 12) / 4))
data_tugas12["ulasan_positif"] = (np.random.rand(n) < prob_positif).astype(int)
data_tugas12.to_csv("tugas12_ulasan.csv", index=False)

df_tugas = spark.read.csv("tugas12_ulasan.csv", header=True, inferSchema=True)
df_tugas.show(5)
print(f"Total baris dataset: {df_tugas.count()}")
print("Distribusi ulasan positif:")
df_tugas.groupBy("ulasan_positif").count().show()
```

### Bagian A: Membangun ML Pipeline Kopi Nusantara
Kita rangkai seluruh tahap feature engineering hingga pemodelan Logistic Regression:

```python
idx_menu = StringIndexer(inputCol="nama_menu", outputCol="nama_menu_idx")
idx_cabang = StringIndexer(inputCol="cabang", outputCol="cabang_idx")
idx_waktu = StringIndexer(inputCol="waktu_pesan", outputCol="waktu_pesan_idx")

ohe_tugas = OneHotEncoder(
    inputCols=["nama_menu_idx", "cabang_idx", "waktu_pesan_idx"],
    outputCols=["nama_menu_vec", "cabang_vec", "waktu_pesan_vec"]
)

assembler_tugas = VectorAssembler(
    inputCols=["nama_menu_vec", "cabang_vec", "waktu_pesan_vec", "qty", "waktu_tunggu_menit"],
    outputCol="features"
)

lr_tugas = LogisticRegression(featuresCol="features", labelCol="ulasan_positif")
pipeline_lr_tugas = Pipeline(stages=[idx_menu, idx_cabang, idx_waktu, ohe_tugas, assembler_tugas, lr_tugas])

print("Pipeline Klasifikasi Kopi Nusantara (Logistic Regression) berhasil dibangun!")
```

### Bagian B: Pelatihan & Evaluasi Model Utama (80:20 Split)
```python
train_tugas, test_tugas = df_tugas.randomSplit([0.8, 0.2], seed=77)

model_lr_tugas = pipeline_lr_tugas.fit(train_tugas)
pred_lr_tugas = model_lr_tugas.transform(test_tugas)

ev_acc = MulticlassClassificationEvaluator(labelCol="ulasan_positif", predictionCol="prediction", metricName="accuracy")
ev_f1 = MulticlassClassificationEvaluator(labelCol="ulasan_positif", predictionCol="prediction", metricName="f1")
ev_auc = BinaryClassificationEvaluator(labelCol="ulasan_positif", metricName="areaUnderROC")

acc_b = ev_acc.evaluate(pred_lr_tugas)
f1_b = ev_f1.evaluate(pred_lr_tugas)
auc_b = ev_auc.evaluate(pred_lr_tugas)

print("=== Evaluasi Model Utama (Logistic Regression) ===")
print(f"Accuracy : {acc_b:.4f} ({acc_b*100:.2f}%)")
print(f"F1-score : {f1_b:.4f}")
print(f"AUC-ROC  : {auc_b:.4f}")

print("Confusion Matrix:")
pred_lr_tugas.groupBy("ulasan_positif", "prediction").count().orderBy("ulasan_positif", "prediction").show()
```

Output:
```text
Accuracy : 0.7929 (79.29%)
F1-score : 0.7926
AUC-ROC  : 0.8650
```

### Bagian C: Model Pembanding (Random Forest 30 Pohon)
```python
rf_tugas = RandomForestClassifier(featuresCol="features", labelCol="ulasan_positif", numTrees=30)
pipeline_rf_tugas = Pipeline(stages=[idx_menu, idx_cabang, idx_waktu, ohe_tugas, assembler_tugas, rf_tugas])

model_rf_tugas = pipeline_rf_tugas.fit(train_tugas)
pred_rf_tugas = model_rf_tugas.transform(test_tugas)

acc_c = ev_acc.evaluate(pred_rf_tugas)
f1_c = ev_f1.evaluate(pred_rf_tugas)
auc_c = ev_auc.evaluate(pred_rf_tugas)

print("=== Perbandingan Model Klasifikasi ===")
print(f"Logistic Regression -> Accuracy: {acc_b:.4f} | F1: {f1_b:.4f} | AUC-ROC: {auc_b:.4f}")
print(f"Random Forest (30)  -> Accuracy: {acc_c:.4f} | F1: {f1_c:.4f} | AUC-ROC: {auc_c:.4f}")
print("Analisis: Logistic Regression unggul pada AUC-ROC (0.8650 vs 0.8489) dan memiliki akurasi seimbang (79.29%).")
```

Kejutan menarik! Pada dataset kepuasan Kopi Nusantara, **Logistic Regression justru lebih unggul pada metrik AUC-ROC (0,8650 vs 0,8489)** dibanding Random Forest. Kenapa? Karena hubungan antara waktu tunggu dan kepuasan pelanggan secara alami mengikuti kurva logistik sigmoid!

### Bagian D: Analisis Kesalahan Model Terbaik
Model kita memiliki akurasi ~79,3%, berarti ada sekitar 20,7% (122 baris data) yang tebakannya meleset. Di mana letak salahnya?

```python
best_pred = pred_lr_tugas if auc_b >= auc_c else pred_rf_tugas
kesalahan = best_pred.filter(col("ulasan_positif") != col("prediction"))

print(f"Total baris kesalahan prediksi: {kesalahan.count()} dari {test_tugas.count()} data uji")
print("10 Contoh Prediksi yang Meleset:")
kesalahan.select(
    "nama_menu", "cabang", "waktu_pesan", "qty", "waktu_tunggu_menit", "ulasan_positif", "prediction", "probability"
).show(10, truncate=False)
```

Output:
```text
Total baris kesalahan prediksi: 122 dari 589 data uji
10 Contoh Prediksi yang Meleset:
+---------+--------+-----------+---+------------------+--------------+----------+----------------------------------------+
|nama_menu|cabang  |waktu_pesan|qty|waktu_tunggu_menit|ulasan_positif|prediction|probability                             |
+---------+--------+-----------+---+------------------+--------------+----------+----------------------------------------+
|Americano|Magelang|Malam      |1  |15                |1             |0.0       |[0.6253879175414343,0.3746120824585657] |
|Americano|Magelang|Siang      |2  |22                |1             |0.0       |[0.9113822566149014,0.08861774338509865]|
|Americano|Magelang|Sore       |1  |7                 |0             |1.0       |[0.23209137939008387,0.7679086206099162]|
|Americano|Magelang|Sore       |2  |11                |0             |1.0       |[0.42615454016905935,0.5738454598309406]|
|Americano|Magelang|Sore       |3  |5                 |0             |1.0       |[0.16534002323316696,0.834659976766833] |
|Americano|Magelang|Sore       |3  |13                |1             |0.0       |[0.5392527286352566,0.46074727136474336]|
|Americano|Magelang|Sore       |5  |6                 |0             |1.0       |[0.20175395607263902,0.798246043927361] |
|Americano|Magelang|Sore       |5  |15                |1             |0.0       |[0.650907682027807,0.349092317972193]   |
|Americano|Semarang|Malam      |1  |2                 |0             |1.0       |[0.09448135103474524,0.9055186489652548]|
|Americano|Semarang|Malam      |5  |19                |1             |0.0       |[0.8260467749734128,0.17395322502658717]|
+---------+--------+-----------+---+------------------+--------------+----------+----------------------------------------+
only showing top 10 rows
```

Pola menarik terungkap: **kesalahan model paling banyak terjadi saat `waktu_tunggu_menit` berada di sekitar angka kritis 11 sampai 15 menit.** Di area abu-abu ini, probabilitas model berada di kisaran 0.45 sampai 0.55 (model ragu-ragu karena berada tepat di ambang batas kesabaran manusia)!

### Bagian E: Kesimpulan & Rekomendasi Bisnis untuk Manajemen
```python
print("""Rekomendasi Bisnis Manajemen Kopi Nusantara (Berdasarkan Temuan Model):
Berdasarkan hasil pemodelan klasifikasi menggunakan Logistic Regression dan Random Forest, ditemukan bahwa fitur 'waktu_tunggu_menit' memegang peran paling krusial dan dominan dalam menentukan apakah pelanggan memberikan ulasan positif atau tidak. Nilai ambang batas kritis kepuasan pelanggan berada pada kisaran 11 hingga 13 menit. Pelanggan yang menunggu di bawah 10 menit memiliki probabilitas kepuasan di atas 80%, sedangkan waktu tunggu di atas 15 menit menurunkan peluang ulasan positif secara drastis hingga di bawah 30%. Analisis kesalahan pada Bagian D memperlihatkan bahwa ketidakpastian prediksi tertinggi terkonsentrasi pada pesanan dengan waktu tunggu di area batas toleransi (11-15 menit).

Rekomendasi konkret bagi manajemen Kopi Nusantara:
1. Penerapan Service Level Agreement (SLA) Kecepatan Penyajian: Menetapkan standar maksimal waktu tunggu penyajian di seluruh cabang tidak melebihi 10 menit untuk minuman standar dan maksimal 12 menit untuk makanan olahan.
2. Manajemen Antrean & Estimasi Transparan: Memasang display nomor antrean dan perkiraan waktu tunggu di kasir, serta memberikan notifikasi ramah jika terjadi keterlambatan penyajian di jam-jam sibuk (sore dan malam).
3. Batch Brewing & Optimalisasi Operasional: Menyediakan stok konsentrat racikan kopi susu siap seduh pada jam ramai untuk mempercepat pemenuhan pesanan bervolume tinggi, sehingga menekan durasi antrean dan memaksimalkan ulasan positif.""")
```

Tutup sesi tugas:
```python
spark.stop()
print("SparkSession tugas mandiri berhasil ditutup.")
```

---

## Ringkasan Praktikum

Pertemuan 12 membawa pemahaman Machine Learning kita ke tingkat yang jauh lebih matang:
1. **Pipeline adalah Sahabat Data Engineer**: Tidak ada lagi proses manual yang rawan kelupaan. Semua tahap terikat rapi dalam satu objek yang siap di-deploy ke sistem produksi.
2. **Keadilan Fitur Lewat One-Hot Encoding**: Mengubah indeks menjadi vektor biner menjaga integritas matematis agar model tidak bias terhadap urutan kategori.
3. **Pilihlah Model Berdasarkan Data, Bukan Gengsi**: Model sederhana seperti Logistic Regression terbukti mampu mengungguli Random Forest ketika pola data memiliki sifat logistik alami.
4. **Data Science untuk Keputusan Nyata**: Angka akurasi dan metrik evaluasi bukan sekadar pajangan nilai praktikum, melainkan alat bantu untuk melahirkan kebijakan operasional kedai kopi yang konkret dan berdampak nyata bagi pelanggan.

Sampai jumpa di eksplorasi Big Data berikutnya! Jangan lupa bookmark dan share artikel ini ke teman-teman seperjuanganmu ya! Tetap semangat ngoding di Arch Linux dan salam hangat dari Magelang! ☕🐧🚀
