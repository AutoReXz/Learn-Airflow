# Hasil verifikasi

Pengujian pada 3 Desember 2026 memakai Docker Compose, Airflow 3.2.2, Python 3.12, Pandas 2.3.3, dan PostgreSQL 16.16. Airflow menjalankan task melalui LocalExecutor. Extract mengambil data langsung dari Open-Meteo Historical Weather API dengan model ERA5.

| Pemeriksaan | Hasil |
| --- | --- |
| Build dan startup Docker Compose | Image berhasil dibangun. Layanan Airflow dan PostgreSQL berstatus sehat. |
| Unit test dan dependensi | 23 tes lulus. `pip check` melaporkan semua dependensi konsisten. Airflow memuat DAG tanpa import error. |
| Jadwal harian | Run terjadwal dengan akhir interval 3 Desember 2026 pukul 07.00 WIB memuat empat baris untuk 23–26 November 2026. Extract, Transform, dan Load berhasil pada percobaan pertama. |
| Backfill historis | Rentang 1–30 Januari 2025 menghasilkan 30 baris dengan 30 tanggal unik. Ketiga task berhasil. |
| Rerun rentang Januari | Ketiga task berhasil. Load melaporkan `Loaded 30 rows (0 inserted or updated)`. Isi baris dan nilai `ingested_at` identik sebelum dan sesudah rerun. |
| Backfill relatif | `{"backfill_days":30}` mengisi 30 tanggal dari 28 Oktober hingga 26 November 2026. Ketiga task berhasil. |
| Transaksi PostgreSQL | Pengujian di schema sementara memverifikasi insert, revisi nilai, nilai `NULL`, dan rollback seluruh batch saat satu baris gagal constraint. |
| Raw, staging, dan XCom | Empat run menghasilkan empat JSON mentah dan empat CSV staging. XCom berisi path, rentang tanggal, dan jumlah baris. |
| Grafik hasil | SVG diekspor dari 30 baris PostgreSQL untuk Januari 2025 dan diperiksa setelah dirender. [Grafik](images/jakarta-weather.svg) |

Percobaan awal dengan image Airflow yang lebih besar mencapai batas ruang penyimpanan lingkungan pengujian. Pengujian selesai setelah beralih ke image Python slim dengan Airflow Standalone dan memakai CA proxy lingkungan melalui override Compose lokal. Verifikasi TLS tetap aktif.

Untuk mengulang pengujian dari komputer sendiri, ikuti langkah instalasi, backfill, dan pengujian di README. [Panduan proyek](../README.md)
