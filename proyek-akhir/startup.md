# Panduan Startup & Manajemen Mesin (`proyek-akhir/`)

Panduan ini berisi perintah terminal untuk menyalakan/mematikan layanan (*services*) yang dibutuhkan selama mengerjakan **TidarMart Data Platform** di lingkungan Arch/CachyOS Linux.

---

## 1. Menyalakan JupyterLab / Jupyter Notebook (`uv`)
Selalu jalankan dari **root repositori** (`/mnt/alterra/repos/praktikum-big-data`) agar `.venv` terbaca otomatis:
```bash
cd /mnt/alterra/repos/praktikum-big-data
uv run jupyter lab
# atau jika lebih suka interface klasik:
# uv run jupyter notebook
```
Lalu buka `proyek-akhir/2505060070_Sholahuddin Ahmad_Proyek.ipynb`.
> [!TIP]
> Pastikan hanya **1 notebook** yang aktif pada satu waktu agar RAM tetap lega (lihat batas RAM di PDF Bagian 4.1).

---

## 2. Menyalakan & Mematikan HDFS (Tahap 1 s/d 8)
HDFS (`Hadoop 3.4.3`) dibutuhkan untuk menyimpan data mentah, Parquet bersih, dan model MLlib.
```bash
# Pastikan layanan SSH aktif (dibutuhkan oleh start-dfs.sh)
sudo systemctl start sshd

# Menyalakan NameNode & DataNode
start-dfs.sh

# Cek apakah NameNode dan DataNode sudah aktif
jps

# Cek kapasitas & status HDFS
hdfs dfsadmin -report | head -n 20
```
Jika sudah selesai sesi pengerjaan (atau sebelum mematikan laptop):
```bash
stop-dfs.sh
```

---

## 3. Generate Dataset Individual (Dilakukan Sekali di Awal)
1. Buka `proyek-akhir/generator_data_proyek.py`, ubah baris `NPM = "2505060070"` (jangan ubah baris lain).
2. Jalankan dari folder `proyek-akhir/`:
```bash
cd /mnt/alterra/repos/praktikum-big-data/proyek-akhir
uv run python generator_data_proyek.py
```
3. Catat output terminal (`NPM`, `SEED = 60070`, `VARIAN = 0`) ke file `2505060070_Sholahuddin Ahmad_Info.txt`.

---

## 4. Menyalakan & Mematikan MongoDB Non-AVX (Khusus Tahap 5)
> [!IMPORTANT]
> **Jangan jalankan `/usr/bin/mongod`!** Binary bawaan Arch tersebut *crash* (`Illegal instruction`) karena CPU tidak mendukung instruksi AVX. Gunakan `mongodb.service` yang sudah dikonfigurasi ke build Non-AVX (`/home/kaky/mongodb/`).

**Saat masuk Tahap 5:**
```bash
sudo systemctl start mongodb
systemctl status mongodb --no-pager
# Tes koneksi:
mongosh --eval "db.runCommand({ ping: 1 })"
```

**Setelah selesai Tahap 5 (WAJIB sebelum masuk Tahap 7 MLlib untuk menghemat RAM ±0,4 GB):**
```bash
sudo systemctl stop mongodb
```

---

## 5. Troubleshooting Cepat
- **Error Java version / UnsupportedClassVersionError:** Pastikan `JAVA_HOME=/usr/lib/jvm/java-11-openjdk` sudah tereksekusi di sel pertama notebook (karena default sistem adalah Java 25).
- **Spark UI (`http://localhost:4040`):** Hanya aktif selama `SparkSession` masih berjalan (sebelum `spark.stop()`). Pastikan Anda mengambil *screenshot* Spark UI di **Tahap 8** sebelum menutup sesi Spark!
- **RAM terasa penuh / Jupyter lambat:** Cek `free -h`, matikan `mongodb.service` jika tidak di Tahap 5, tutup tab browser yang tidak perlu, dan pastikan tidak ada `cache()` Spark yang lupa di-`unpersist()`.
