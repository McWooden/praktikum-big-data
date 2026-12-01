# Perbandingan Estimasi Performa: Arch/CachyOS Native (`uv`) vs Ubuntu VirtualBox (`conda`)

> [!NOTE]
> Angka di bawah ini adalah **perkiraan teknis (estimasi arsitektural)**, bukan hasil benchmark langsung pada VM Ubuntu, karena pengujian hanya dijalankan di mesin host Arch/CachyOS.

---

## 1. Perbandingan Komponen Lingkungan

| Aspek | Lingkungan Anda (Arch/CachyOS + `uv`) | Lingkungan Standar Praktikum (Ubuntu VirtualBox + `conda`) | Estimasi Dampak Performa |
| :--- | :--- | :--- | :--- |
| **Eksekusi CPU** | **Native (Bare-Metal)** langsung di hardware | **VirtualBox Hypervisor** (overhead CPU & context switch) | **~10–20% lebih cepat** di bare-metal untuk komputasi JVM/Spark |
| **Disk I/O (CSV/Parquet/HDFS)** | Langsung ke SSD/HDD host melalui kernel Linux | Melewati virtual disk (`.vdi`) + emulasi controller | **~25–45% lebih cepat** saat tulis/baca 2 juta baris & Parquet |
| **Overhead RAM OS** | Minimal (~0,4–0,6 GB saat idle, tanpa `snapd`) | Host OS + Guest Ubuntu Desktop + `snapd` (±0,8–1,2 GB di guest saja) | **Lebih tahan OOM** & lebih jarang *swap* saat `1536m` Spark driver aktif |
| **Package Manager (`uv` vs `conda`)** | `uv` (Rust-based, `.venv` ringan) | `conda` (Python/C++ solver, env lebih besar di disk) | **~5–10× lebih cepat** saat *resolve/install* paket; saat runtime Python kecepatannya **sama** |

---

## 2. Perkiraan Dampak ke Pipeline TidarMart

- **Ingesti HDFS & Tulis Parquet (Tahap 1 & 3):** Karena banyak operasi Disk I/O, mesin native diperkirakan **~25–40% lebih cepat** dibanding di dalam VirtualBox `.vdi`.
- **Analitik Batch & MLlib (Tahap 4 & 7):** Karena dibatasi konfigurasi Spark yang sama (`local[2]`, `1536m`), selisihnya lebih moderat (**~15–25% lebih cepat**) dan jauh lebih stabil (minim risiko *hang* akibat RAM host terbagi ke VM).
- **Keseluruhan Pengalaman Kerja:** Estimasi gabungan terasa **~20–35% lebih responsif** secara keseluruhan, terutama saat JupyterLab, HDFS, dan Spark berjalan bersamaan.

---

## 3. Kemudahan Instalasi & Eksplorasi Sistem (`pacman` vs `apt`)

- **Package Manager (`pacman` + AUR vs `apt` + `snap`):**
  - `pacman` di Arch sangat cepat, sintaksnya ringkas (`pacman -S`, `-Syu`, `-Rns`), dan tidak memaksa paket lewat `snap` yang lambat atau memakan ruang ekstra.
  - Dengan **AUR** (*Arch User Repository*), paket spesifik (seperti `jdk11-openjdk`, `mongodb-bin`, atau tool CLI modern) mudah ditemukan tanpa perlu menambah banyak PPA pihak ketiga seperti di Ubuntu.
- **Eksplorasi & Kontrol Penuh:**
  - Arch menganut prinsip *Keep It Simple*—tidak menyembunyikan konfigurasi di balik lapisan abstraksi berat. Anda bisa langsung melihat dan mengontrol service (`systemd` untuk `sshd` & `mongodb.service`), versi Java (`archlinux-java` / `JAVA_HOME`), dan alokasi RAM dengan transparan, dibantu dokumentasi **Arch Wiki** yang sangat lengkap.
