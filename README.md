# ETL Cuaca Harian Jakarta dengan Apache Airflow

Pipeline ini mengambil data reanalisis ERA5 melalui Open-Meteo, memvalidasi dan merapikannya dengan Pandas, lalu menyimpannya di PostgreSQL. Apache Airflow 3.2.2 menjalankan tiga task terpisah dan Docker Compose menyiapkan seluruh layanan lokal. [Riset dataset dan alternatif proyek](docs/dataset-research.md)

## Mulai dari sini

Prasyaratnya Docker Engine atau Docker Desktop dengan Compose v2, Python 3 untuk membuat konfigurasi lokal, dan akses internet untuk membangun image serta mengambil data Open-Meteo.

```bash
git clone https://github.com/AutoReXz/Learn-Airflow.git
cd Learn-Airflow
python3 scripts/setup_env.py
docker compose up --build -d --wait
docker compose ps
```

Buka `http://localhost:8080` dengan pengguna `admin`. Airflow membuat kata sandi UI lokal saat layanan API mulai. Jalankan perintah berikut untuk membacanya dari volume Docker.

```bash
docker compose exec airflow cat /opt/airflow/weather-data/ui-passwords.json
```

File `.env` dibuat sekali dengan kata sandi PostgreSQL dan kunci Airflow acak. Simpan file tersebut selama volume digunakan. Port UI dipublikasikan hanya ke loopback. Ubah `AIRFLOW_PORT` di `.env` jika port 8080 sudah dipakai. Compose menjalankan `airflow standalone` dengan LocalExecutor untuk mengelola API, scheduler, dan pemrosesan DAG dalam satu kontainer. Airflow dan tabel cuaca memakai database terpisah dalam satu layanan PostgreSQL lokal. Docker menjalankan inisialisasi schema saat volume PostgreSQL masih kosong.

Setelah DAG muncul di UI dan daftar DAG, aktifkan jadwalnya. Tombol **Trigger** di UI juga bisa dipakai untuk menjalankan pipeline segera.

```bash
docker compose exec airflow airflow dags list
docker compose exec airflow airflow dags unpause jakarta_weather_daily
docker compose exec airflow airflow dags trigger jakarta_weather_daily
```

Lihat status ketiga task dan log masing-masing pada tab **Grid**. Jika DAG belum muncul setelah startup, cek status dan log proses yang membaca file DAG.

```bash
docker compose exec airflow airflow dags list-import-errors
docker compose logs --tail 60 airflow
```

## Cara kerja pipeline

```mermaid
flowchart LR
  API[Open-Meteo ERA5] --> E[Extract]
  E -->|JSON mentah| Raw[(Volume Docker)]
  E -->|XCom berisi path dan rentang| T[Transform]
  Raw --> T
  T -->|CSV tervalidasi| Stage[(Volume Docker)]
  T -->|XCom berisi path dan jumlah baris| L[Load]
  Stage --> L
  L -->|Upsert| DB[(PostgreSQL weather_daily)]
  DB --> C[Grafik SVG]
```

| Task | Yang terjadi |
| --- | --- |
| Extract | Hari **D** berasal dari akhir interval Airflow dalam `Asia/Jakarta`. Jadwal berjalan setiap **07.00 WIB** dan meminta **D-10 hingga D-7** secara inklusif. Empat tanggal ini saling tumpang tindih dengan run sebelumnya. ERA5 biasanya tersedia setelah sekitar lima hari. JSON mentah disimpan per run dan HTTP dibatasi dengan timeout koneksi 5 detik dan baca 30 detik. Timeout jaringan, HTTP 408/429, dan 5xx dapat dicoba ulang hingga tiga kali dengan jeda yang bertambah. |
| Transform | Pandas mengubah array harian menjadi satu baris per tanggal. Task memeriksa zona waktu, urutan dan kelengkapan tanggal, panjang kolom, satuan, angka terbatas, suhu minimum ≤ maksimum, dan presipitasi ≥ 0. Nilai kosong parsial disimpan sebagai `NULL` dan dicatat di log. Hari tanpa nilai cuaca sama sekali gagal validasi. CSV ditulis secara atomik ke volume yang sama. |
| Load | Task membaca CSV, mengambil kredensial dari Airflow Connection `weather_postgres`, lalu memuat satu batch dalam satu transaksi. Primary key `(location_id, weather_date)` mencegah duplikat. Upsert hanya mengubah baris saat nilainya berbeda, sehingga `ingested_at` tetap sama pada rerun dengan data identik. Log mencatat jumlah baris yang diproses dan yang berubah. |

Setiap task dibatasi hingga dua menit per percobaan. Payload ditulis ke volume `weather-files` di bawah `raw/` dan `staging/`. XCom membawa metadata saja. `catchup=False` membuat scheduler tidak otomatis mengantre seluruh riwayat saat pertama kali diaktifkan. [Airflow DAG runs](https://airflow.apache.org/docs/apache-airflow/3.2.2/core-concepts/dag-run.html) · [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)

Untuk memeriksa file dan data yang sudah dimuat, jalankan perintah berikut.

```bash
docker compose exec airflow ls -R /opt/airflow/weather-data/raw /opt/airflow/weather-data/staging
docker compose exec postgres psql -U airflow -d weather -c \
  "SELECT weather_date, temp_min_c, temp_max_c, precipitation_mm
   FROM weather_daily WHERE location_id = 'jakarta' ORDER BY weather_date DESC LIMIT 10;"
```

## Backfill 30 hari

Picu satu run manual untuk mengisi 30 tanggal berurutan, dari **D-36 hingga D-7**. Untuk run manual, D adalah tanggal WIB dari waktu pemicu yang dicatat Airflow. Ketiga task dan aturan validasinya sama dengan run harian.

```bash
docker compose exec airflow airflow dags trigger jakarta_weather_daily \
  --conf '{"backfill_days":30}'
```

Gunakan rentang eksplisit jika ingin mereproduksi grafik contoh atau mengulangi tanggal tertentu. Kedua batas tanggal termasuk dalam permintaan. Run menerima 1–30 hari dengan batas akhir paling baru D-7.

```bash
docker compose exec airflow airflow dags trigger jakarta_weather_daily \
  --conf '{"start_date":"2025-01-01","end_date":"2025-01-30"}'
```

Setelah run selesai, kueri berikut seharusnya menampilkan **30 baris** dan **30 tanggal unik**. Ulangi run dengan rentang yang sama untuk menguji idempotensi, lalu periksa jumlah baris dan log task **load**. Jika sumber tidak merevisi data, log menampilkan `0 inserted or updated` pada run kedua.

```bash
docker compose exec postgres psql -U airflow -d weather -c \
  "SELECT COUNT(*) AS rows_loaded, COUNT(DISTINCT weather_date) AS unique_dates,
          MIN(weather_date) AS first_date, MAX(weather_date) AS last_date
   FROM weather_daily
   WHERE location_id = 'jakarta' AND weather_date BETWEEN '2025-01-01' AND '2025-01-30';"
```

## Visualisasi

![Grafik suhu minimum, suhu maksimum, dan presipitasi Jakarta pada 1–30 Januari 2025](docs/images/jakarta-weather.svg)

Grafik membaca hasil dari tabel PostgreSQL. `precipitation_mm` adalah total presipitasi dalam milimeter dan tanggal mengikuti WIB. Data grafik berasal dari Open-Meteo dengan model reanalisis ERA5. [Sumber dan atribusi dataset](docs/dataset-research.md#sampel-yang-tersedia-di-repo)

Untuk membuat ulang grafik, selesaikan backfill bertanggal lalu ekspor SVG. Hilangkan `--start` dan `--end` untuk mengambil 30 baris terakhir.

```bash
docker compose exec -T airflow python -m weather_etl.plot \
  --start 2025-01-01 --end 2025-01-30 > docs/images/jakarta-weather-local.svg
```

## Pengujian dan struktur repo

```bash
docker compose config --quiet
docker compose exec -T airflow python -m pytest -q -p no:cacheprovider
```

Tes memeriksa jadwal dan dependensi DAG, rentang tanggal, permintaan HTTP melalui mock, validasi payload, serta penulisan dan pembacaan staging CSV. [Catatan pengujian end-to-end](docs/verification.md)

| Lokasi | Isi |
| --- | --- |
| [`dags/`](dags/) | Orkestrasi tiga task, jadwal, dan pengaturan retry |
| [`src/weather_etl/`](src/weather_etl/) | Ekstraksi, validasi, load PostgreSQL, dan pembuat grafik |
| [`sql/`](sql/) | Inisialisasi database dan schema tabel |
| [`tests/`](tests/) | Pengujian DAG dan pipeline |
| [`scripts/`](scripts/) | Pembuatan kredensial lokal |
| [`data/samples/`](data/samples/) | Sampel kecil dari riset sumber data |
| [`compose.yaml`](compose.yaml) dan [`Dockerfile`](Dockerfile) | Layanan lokal dan image Python/Airflow |

Hentikan layanan dengan `docker compose down`. Volume menyimpan database, log, dan hasil ekstraksi untuk sesi berikutnya.
