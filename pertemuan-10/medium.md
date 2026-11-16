# Saat Data Menolak Diam: Membangun Real-Time Streaming Pipeline Kopi Nusantara dengan PySpark di Arch Linux

**Sholahuddin Ahmad**  
*9 min read · Nov 8, 2026*

---

Di pertemuan-pertemuan sebelumnya, seluruh data yang kita olah itu anteng di tempatnya. Baik itu CSV ribuan baris, Parquet terkompresi di HDFS, maupun dokumen NoSQL di MongoDB—semuanya sudah "lengkap tersimpan" sebelum kita panggil `spark.read`. Tapi di dunia industri nyata, data itu nggak pernah tidur: transaksi kasir masuk per detik, pesanan ojek online terus berdering, dan sensor IoT ngirim metrik tanpa henti. Menunggu data "selesai" baru diolah itu mustahil, karena datanya memang nggak ada ujungnya!

Kali ini kita bakal menyelami dunia pemrosesan data bergerak: **Spark Structured Streaming**, mengamati akumulasi data *near real-time*, sampai bikin *real-time dashboard* dan *Parquet file sink* untuk kedai favorit kita, Kopi Nusantara.

Press enter or click to view image in full size

Kenalin lagi, aku Huddin—mahasiswa Teknologi Informasi yang makin terbiasa menikmati hidup tenteram di **Arch Linux / CachyOS**. 

Berita baiknya di Pertemuan 10 ini: **nggak ada instalasi paket baru sama sekali!** Spark Structured Streaming itu udah sepaket (*built-in*) di dalam Apache Spark 3.5.9 yang kita pasang sejak awal semester. Jadi kita nggak perlu pusing buka AUR lagi, cukup panggil `spark_init` sakti kita yang mengunci runtime di OpenJDK 11, dan atur jumlah partisi shuffle biar laptop Celeron dua core kesayangan kita tetap dingin:

```python
from spark_init import spark, F
# Kurangi partisi shuffle default (200) jadi 4 biar CPU laptop kita adem
spark.conf.set("spark.sql.shuffle.partitions", "4")
```

Yaudah lah, mesin aman, mari kita kupas konsepnya dulu sebelum coding.

---

## The Big Picture: Batch vs Streaming, Kenapa Micro-Batch?

Biar gampang dicerna, kita pakai analogi kasir di kedai kopi Kopi Nusantara anjayy~

1. **Batch Processing (Pertemuan 1–9)** itu kayak kasir yang ngumpulin seluruh nota transaksi seharian di dalam laci. Pas jam tutup toko jam 10 malam, baru deh semua nota dihitung total omsetnya sekaligus. Hasilnya akurat, tapi manajer toko nggak bisa tahu detik itu juga cabang mana yang lagi ramai.
2. **Stream Processing (Pertemuan 10)** itu kayak kasir modern yang layarnya langsung terhubung ke dashboard bos. Setiap kali ada pelanggan beli satu cup Kopi Susu Aren, detik itu juga angka omset di layar manajer langsung bertambah naik (*near real-time*).
3. **Micro-Batch Architecture di Spark**: Alih-alih memproses satu per satu data murni yang boros *overhead* jaringan, Spark Structured Streaming secara cerdik membagi aliran data menjadi "rombongan mini" (*micro-batch*) setiap beberapa detik. Kerennya lagi, kita memakai **DataFrame API yang sama persis** dengan yang sudah kita pelajari sejak dulu!

```python
# Inti Pipeline Structured Streaming:
# 1. BACA aliran data secara inkremental (Wajib pakai schema eksplisit!)
df_stream = spark.readStream.format("csv").schema(skema).load("folder_stream")

# 2. TRANSFORMASI (Sintaks sama persis seperti DataFrame biasa)
agregasi = df_stream.groupBy("nama_cabang").agg(F.sum("total_harga").alias("total_omset"))

# 3. TULIS ke sink (Memory Sink untuk dashboard atau File Parquet untuk storage)
query = agregasi.writeStream.outputMode("complete").format("memory").queryName("dashboard").start()
```

Simpel, elegan, daaan super terstruktur 😎🤙

---

## Waktunya Pemanasan

Seperti biasa kita buka terminal dan masuk ke workspace praktikum kita:

```bash
# Masuk ke repositori praktikum
cd /mnt/alterra/repos/praktikum-big-data/pertemuan-10

# Jalankan Jupyter Notebook di dalam virtual environment uv
uv run jupyter notebook
```

---

## Main Lab: Eksplorasi Structured Streaming & Window Waktu

Buka berkas `main.ipynb` untuk menjalankan eksperimen dasar lab. Di notebook, kode ditulis ringkas dan bersih. Di sini kita bahas tuntas cara kerjanya!

### 1. Inisialisasi SparkSession & Folder Simulasi
Karena kita belum menyalakan klaster Apache Kafka yang berat, cara standar industri untuk mensimulasikan data streaming secara lokal adalah dengan **Folder Monitoring**. Spark akan terus memantau sebuah folder; begitu ada berkas CSV baru yang masuk, Spark otomatis menganggapnya sebagai *micro-batch* data baru.

```python
from spark_init import spark, F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
import os
import shutil
import time
import pandas as pd
from datetime import datetime

spark.conf.set("spark.sql.shuffle.partitions", "4")

folder_stream = "simulasi_stream_transaksi"
folder_checkpoint = "checkpoint_pertemuan10"

shutil.rmtree(folder_stream, ignore_errors=True)
shutil.rmtree(folder_checkpoint, ignore_errors=True)
os.makedirs(folder_stream, exist_ok=True)

print(f"⚡ SparkSession aktif. Folder streaming '{folder_stream}' siap.")
```

### 2. Definisi Skema Eksplisit (Wajib StructType!)
> **Pertanyaan Penting:** Kenapa di batch kita bisa santai pakai `inferSchema=True`, tapi di streaming **wajib hukumnya** mendefinisikan `StructType`?  
> Karena pada data streaming, data itu **unbounded** (belum semuanya ada). Spark nggak bisa "menunggu semua file selesai" buat menebak tipe datanya. Jadi skema wajib disepakati di awal sebagai kontrak data!

```python
skema_transaksi = StructType([
    StructField("trx_id", StringType(), True),
    StructField("kota", StringType(), True),
    StructField("kategori", StringType(), True),
    StructField("pendapatan", IntegerType(), True),
])

print("Skema transaksi terdefinisi:")
print(skema_transaksi)
```

### 3. Membangun Streaming Query Agregasi Kota
Kita buat pipeline agregasi dengan `outputMode("complete")` dan format `memory`. Mode `complete` artinya setiap kali ada data baru, Spark akan menimpa dan menampilkan ulang seluruh tabel hasil agregasi terbaru:

```python
# Pastikan query lama dihentikan jika cell di-run ulang
for q in spark.streams.active:
    if q.name == "hasil_agregasi":
        q.stop()

df_stream = spark.readStream \
    .format("csv") \
    .schema(skema_transaksi) \
    .option("header", True) \
    .load(folder_stream)

agregasi_stream = df_stream.groupBy("kota").agg(
    F.sum("pendapatan").alias("total_pendapatan"),
    F.count("trx_id").alias("jumlah_transaksi")
)

query1 = agregasi_stream.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("hasil_agregasi") \
    .start()

print("Status query 1:", query1.status)
```

Press enter or click to view image in full size

### 4. Mengalirkan Data Batch 1 & Batch 2
Mari kita buktikan keajaiban *stateful stream processing*. Kita simulasikan kedatangan dua berkas CSV bertahap:

```python
# Batch 1 Masuk
pd.DataFrame({
    "trx_id": ["T1", "T2", "T3"],
    "kota": ["Magelang", "Solo", "Magelang"],
    "kategori": ["Elektronik", "Fashion", "Makanan"],
    "pendapatan": [150000, 200000, 75000],
}).to_csv(f"{folder_stream}/batch_1.csv", index=False)

time.sleep(2)
query1.processAllAvailable()
spark.sql("SELECT * FROM hasil_agregasi ORDER BY total_pendapatan DESC").show()

# Batch 2 Masuk beberapa saat kemudian
pd.DataFrame({
    "trx_id": ["T4", "T5"],
    "kota": ["Magelang", "Yogyakarta"],
    "kategori": ["Fashion", "Elektronik"],
    "pendapatan": [300000, 500000],
}).to_csv(f"{folder_stream}/batch_2.csv", index=False)

time.sleep(2)
query1.processAllAvailable()
spark.sql("SELECT * FROM hasil_agregasi ORDER BY total_pendapatan DESC").show()
```

Perhatikan tabel outputnya: Kota **Magelang** yang tadinya punya pendapatan Rp 225.000 di Batch 1, otomatis melonjak jadi Rp 525.000 setelah Batch 2 masuk. Spark mengingat *state* masa lalu tanpa kita suruh hitung ulang dari nol!

Setelah selesai, selalu hentikan streaming query:
```python
query1.stop()
print("Streaming query 1 dihentikan. Status aktif:", query1.isActive)
```

Press enter or click to view image in full size

### 5. Agregasi Berbasis Window Waktu (Tumbling Window)
Bukan cuma kategori, streaming juga jagonya menghitung event berdasarkan rentang waktu (misalnya: total omset per 1 menit):

```python
# Pastikan query lama dihentikan jika cell di-run ulang
for q in spark.streams.active:
    if q.name == "hasil_window":
        q.stop()

skema_dengan_waktu = StructType([
    StructField("trx_id", StringType(), True),
    StructField("kota", StringType(), True),
    StructField("pendapatan", IntegerType(), True),
    StructField("waktu_transaksi", TimestampType(), True),
])

folder_stream2 = "simulasi_stream_waktu"
shutil.rmtree(folder_stream2, ignore_errors=True)
os.makedirs(folder_stream2, exist_ok=True)

df_stream2 = spark.readStream \
    .format("csv") \
    .schema(skema_dengan_waktu) \
    .option("header", True) \
    .load(folder_stream2)

# Tumbling window 1 menit
agregasi_window = df_stream2.groupBy(
    F.window(F.col("waktu_transaksi"), "1 minute")
).agg(
    F.sum("pendapatan").alias("total_pendapatan"),
    F.count("trx_id").alias("jumlah_transaksi")
)

query2 = agregasi_window.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("hasil_window") \
    .start()

waktu_sekarang = datetime.now()
pd.DataFrame({
    "trx_id": ["W1", "W2"],
    "kota": ["Semarang", "Solo"],
    "pendapatan": [120000, 180000],
    "waktu_transaksi": [waktu_sekarang.strftime("%Y-%m-%d %H:%M:%S")] * 2,
}).to_csv(f"{folder_stream2}/batch_w1.csv", index=False)

time.sleep(2)
query2.processAllAvailable()
spark.sql("SELECT window.start, window.end, total_pendapatan, jumlah_transaksi FROM hasil_window").show(truncate=False)

query2.stop()
```

Press enter or click to view image in full size

---

## Latihan Mandiri Lab

Di sesi latihan, kita diminta menghitung rata-rata (`avg`) pendapatan berdasarkan kategori:

```python
folder_latihan = "latihan10_stream"
shutil.rmtree(folder_latihan, ignore_errors=True)
os.makedirs(folder_latihan, exist_ok=True)

skema_latihan = StructType([
    StructField("trx_id", StringType(), True),
    StructField("kategori", StringType(), True),
    StructField("pendapatan", IntegerType(), True),
])

df_stream_latihan = spark.readStream \
    .format("csv") \
    .schema(skema_latihan) \
    .option("header", True) \
    .load(folder_latihan)

# Soal 1: Rata-rata pendapatan per kategori
for q in spark.streams.active:
    if q.name == "latihan_agg":
        q.stop()

agregasi_latihan = df_stream_latihan.groupBy("kategori").agg(
    F.avg("pendapatan").alias("rata_rata_pendapatan"),
    F.count("trx_id").alias("jumlah_transaksi")
)

query_latihan = agregasi_latihan.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("latihan_agg") \
    .start()

# Soal 2: Batch 1 Masuk
pd.DataFrame({
    "trx_id": ["L1", "L2", "L3"],
    "kategori": ["Elektronik", "Makanan", "Elektronik"],
    "pendapatan": [200000, 50000, 400000]
}).to_csv(f"{folder_latihan}/batch_latihan_1.csv", index=False)

time.sleep(2)
query_latihan.processAllAvailable()
spark.sql("SELECT * FROM latihan_agg").show()

# Soal 3: Batch 2 Masuk (Elektronik & Makanan)
pd.DataFrame({
    "trx_id": ["L4", "L5"],
    "kategori": ["Elektronik", "Makanan"],
    "pendapatan": [600000, 150000]
}).to_csv(f"{folder_latihan}/batch_latihan_2.csv", index=False)

time.sleep(2)
query_latihan.processAllAvailable()
spark.sql("SELECT * FROM latihan_agg").show()

query_latihan.stop()
```

---

## Tugas Praktikum: Dashboard Pemantauan Real-Time Kedai “Kopi Nusantara”

Kembali ke semesta kedai kopi kita! Kali ini jajaran manajemen Kopi Nusantara menuntut agar performa omset tiap cabang (Magelang, Yogyakarta, Semarang) dan lonjakan pesanan per menit bisa dipantau langsung detik per detik, bukan nunggu laporan bulanan lagi.

Buka berkas `tugas.ipynb` untuk melihat eksekusi rapinya.

### Bagian A: Menyiapkan Streaming Source
Kita buat skema pesanan terstruktur lengkap dengan kolom `waktu_pesan` bertipe Timestamp:

```python
from spark_init import spark, F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
import os
import shutil
import time
import pandas as pd
from datetime import datetime

# Hentikan query aktif sebelumnya jika ada
for q in spark.streams.active:
    q.stop()

spark.conf.set("spark.sql.shuffle.partitions", "4")

folder_tugas = "tugas10_stream"
folder_output = "tugas10_output"
folder_checkpoint = "tugas10_checkpoint"

shutil.rmtree(folder_tugas, ignore_errors=True)
shutil.rmtree(folder_output, ignore_errors=True)
shutil.rmtree(folder_checkpoint, ignore_errors=True)
os.makedirs(folder_tugas, exist_ok=True)

skema_pesanan = StructType([
    StructField("pesanan_id", StringType(), True),
    StructField("nama_cabang", StringType(), True),
    StructField("nama_menu", StringType(), True),
    StructField("qty", IntegerType(), True),
    StructField("harga_satuan", IntegerType(), True),
    StructField("waktu_pesan", TimestampType(), True),
])

df_stream_tugas = spark.readStream \
    .format("csv") \
    .schema(skema_pesanan) \
    .option("header", True) \
    .load(folder_tugas)

print("Streaming Source Bagian A Siap. isStreaming:", df_stream_tugas.isStreaming)
```

Press enter or click to view image in full size

### Bagian B: Streaming Query Agregasi Omset per Cabang
Menghitung `total_harga = qty * harga_satuan`, lalu di-`groupBy("nama_cabang")`:

```python
for q in spark.streams.active:
    if q.name == "agregasi_cabang":
        q.stop()

df_dengan_total = df_stream_tugas.withColumn("total_harga", F.col("qty") * F.col("harga_satuan"))

agregasi_cabang = df_dengan_total.groupBy("nama_cabang").agg(
    F.sum("total_harga").alias("total_omset"),
    F.count("pesanan_id").alias("jumlah_pesanan")
)

query_cabang = agregasi_cabang.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("agregasi_cabang") \
    .start()

print("Query Bagian B (agregasi_cabang) aktif:", query_cabang.isActive)
```

### Bagian C: Streaming Query Window Waktu 2 Menit
Secara paralel, satu folder streaming yang sama bisa kita pasangi query kedua untuk memantau omset per rentang waktu 2 menit:

```python
for q in spark.streams.active:
    if q.name == "agregasi_waktu":
        q.stop()

df_stream_waktu = spark.readStream \
    .format("csv") \
    .schema(skema_pesanan) \
    .option("header", True) \
    .load(folder_tugas)

df_waktu_total = df_stream_waktu.withColumn("total_harga", F.col("qty") * F.col("harga_satuan"))

agregasi_waktu = df_waktu_total.groupBy(
    F.window(F.col("waktu_pesan"), "2 minutes")
).agg(
    F.sum("total_harga").alias("total_omset_window"),
    F.count("pesanan_id").alias("jumlah_pesanan")
)

query_waktu = agregasi_waktu.writeStream \
    .outputMode("complete") \
    .format("memory") \
    .queryName("agregasi_waktu") \
    .start()

print("Query Bagian C (agregasi_waktu) aktif:", query_waktu.isActive)
```

### Bagian D: Simulasi Aliran 3 Batch Data Pesanan
Mari kita suntikkan 3 batch data pesanan secara berkala:

```python
# Batch 1
now = datetime.now()
pd.DataFrame({
    "pesanan_id": ["P001", "P002", "P003"],
    "nama_cabang": ["Magelang", "Yogyakarta", "Semarang"],
    "nama_menu": ["Kopi Susu Gula Aren", "Americano Dingin", "Caramel Macchiato"],
    "qty": [2, 1, 3],
    "harga_satuan": [22000, 20000, 28000],
    "waktu_pesan": [now.strftime("%Y-%m-%d %H:%M:%S")] * 3
}).to_csv(f"{folder_tugas}/batch_pesanan_1.csv", index=False)

time.sleep(2)
query_cabang.processAllAvailable()
query_waktu.processAllAvailable()
print("=== HASIL MONITORING CABANG SETELAH BATCH 1 ===")
spark.sql("SELECT * FROM agregasi_cabang ORDER BY total_omset DESC").show()

# Batch 2
now = datetime.now()
pd.DataFrame({
    "pesanan_id": ["P004", "P005", "P006"],
    "nama_cabang": ["Magelang", "Semarang", "Magelang"],
    "nama_menu": ["V60 Arabika Menoreh", "Tubruk Robusta Temanggung", "Cireng Bumbu Rujak"],
    "qty": [2, 4, 2],
    "harga_satuan": [26000, 16000, 15000],
    "waktu_pesan": [now.strftime("%Y-%m-%d %H:%M:%S")] * 3
}).to_csv(f"{folder_tugas}/batch_pesanan_2.csv", index=False)

time.sleep(2)
query_cabang.processAllAvailable()
query_waktu.processAllAvailable()
print("=== HASIL MONITORING CABANG SETELAH BATCH 2 ===")
spark.sql("SELECT * FROM agregasi_cabang ORDER BY total_omset DESC").show()

# Batch 3
now = datetime.now()
pd.DataFrame({
    "pesanan_id": ["P007", "P008", "P009", "P010"],
    "nama_cabang": ["Yogyakarta", "Yogyakarta", "Semarang", "Magelang"],
    "nama_menu": ["Espresso Nusantara", "Roti Bakar Cokelat", "Nasi Goreng Mercon", "Kopi Susu Gula Aren"],
    "qty": [3, 2, 1, 5],
    "harga_satuan": [18000, 18000, 28000, 22000],
    "waktu_pesan": [now.strftime("%Y-%m-%d %H:%M:%S")] * 4
}).to_csv(f"{folder_tugas}/batch_pesanan_3.csv", index=False)

time.sleep(2)
query_cabang.processAllAvailable()
query_waktu.processAllAvailable()
print("=== HASIL MONITORING CABANG SETELAH BATCH 3 ===")
spark.sql("SELECT * FROM agregasi_cabang ORDER BY total_omset DESC").show()

print("=== HASIL MONITORING WINDOW WAKTU 2 MENIT ===")
spark.sql("SELECT window.start, window.end, total_omset_window, jumlah_pesanan FROM agregasi_waktu").show(truncate=False)
```

Press enter or click to view image in full size

### Bagian E: File Sink Parquet Berkelanjutan (Append Mode)
Selain tabel di RAM (*memory* sink), data streaming mentah juga bisa langsung dialirkan menjadi arsip berkas Parquet di disk lokal dengan mode `append`:

```python
try:
    if "query_file_sink" in locals() and query_file_sink.isActive:
        query_file_sink.stop()
except Exception:
    pass

query_file_sink = df_stream_tugas.writeStream \
    .format("parquet") \
    .option("path", folder_output) \
    .option("checkpointLocation", folder_checkpoint) \
    .outputMode("append") \
    .start()

print("File sink Parquet aktif:", query_file_sink.isActive)

now = datetime.now()
pd.DataFrame({
    "pesanan_id": ["P011", "P012"],
    "nama_cabang": ["Solo", "Magelang"],
    "nama_menu": ["Caramel Macchiato", "Kentang Goreng Bolognese"],
    "qty": [2, 1],
    "harga_satuan": [28000, 22000],
    "waktu_pesan": [now.strftime("%Y-%m-%d %H:%M:%S")] * 2
}).to_csv(f"{folder_tugas}/batch_pesanan_4.csv", index=False)

time.sleep(4)
query_file_sink.processAllAvailable()

print("Daftar berkas fisik Parquet di folder output:")
for f in os.listdir(folder_output):
    if f.endswith(".parquet"):
        print("-", f)

df_verifikasi_parquet = spark.read.parquet(folder_output)
print(f"Total baris data tersimpan di Parquet: {df_verifikasi_parquet.count()} baris")
df_verifikasi_parquet.show()
```

### Bagian F: Cleanup Seluruh Query
Di akhir pipeline, tutup seluruh streaming query agar memori JVM tetap bersih:

```python
query_cabang.stop()
query_waktu.stop()
query_file_sink.stop()

print("Semua streaming query berhasil dihentikan dengan aman.")
```

Press enter or click to view image in full size

---

## Akhirnya Kita Sampai di Akhir Halaman

Daaaann itu dia keseruan kita di Pertemuan 10! Dari yang awalnya cuma bisa baca tabel CSV/Parquet beku, sekarang kita resmi naik kelas bisa menjinakkan aliran data yang terus bergerak tanpa henti.

Konsep micro-batch dan streaming window ini bener-bener membuka mata betapa hebatnya arsitektur Apache Spark. Dengan API yang sama persis, kita bisa ngolah data statis masa lalu maupun data hidup masa kini tanpa harus belajar bahasa baru dari nol.

Kalau ada pertanyaan seputar Structured Streaming, sink Parquet, atau konfigurasi Arch Linux, langsung aja lempar di kolom komentar di bawah. Aku Huddin, pamit undur diri dulu. Sampai ketemu di pertemuan berikutnya! 👋😎

---

### Referensi
* Alifia Revan Prananda, S.Pd., M.Eng. (2026) *Modul Praktikum Big Data: Pertemuan 10 — Pemrosesan Data Streaming dengan Spark Structured Streaming*. Universitas Tidar.
* Apache Spark Documentation (2026) *Structured Streaming Programming Guide (Spark 3.5.9 Release)*.

### Source Code
* [praktikum-big-data/pertemuan-10 at main · McWooden/praktikum-big-data](https://github.com/McWooden/praktikum-big-data/tree/main/pertemuan-10)
