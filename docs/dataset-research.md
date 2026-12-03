# Dataset gratis untuk latihan ETL Apache Airflow

Mulai dengan **Open-Meteo** untuk membangun ETL cuaca harian Jakarta dengan Python, Pandas, dan PostgreSQL. Sampel tujuh hari tersedia di repo untuk latihan offline. Pilih **Frankfurter** jika ingin mulai dari JSON yang berbentuk tabel, **BMKG** untuk mengarsipkan versi prakiraan wilayah Indonesia, atau **USGS** untuk menangani revisi data kejadian.

## Perbandingan sumber

| Sumber resmi | Format dan struktur | Autentikasi | Pembaruan dan batas akses | Tingkat |
| --- | --- | --- | --- | --- |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | JSON dengan array per variabel dalam `daily` | Tanpa API key untuk layanan gratis | ERA5 diperbarui harian dengan jeda sekitar 5 hari. Layanan gratis untuk penggunaan nonkomersial, dengan batas kurang dari 10.000 panggilan per hari, 5.000 per jam, dan 600 per menit. [Ketentuan](https://open-meteo.com/en/terms) | Pemula |
| [Frankfurter v2](https://frankfurter.dev/) | JSON, CSV, atau NDJSON. Baris berisi `date`, `base`, `quote`, dan `rate`. | Tanpa akun atau API key | Kurs referensi diperbarui saat penyedia menerbitkan data, biasanya pada hari kerja. Ada pembatasan laju tanpa kuota harian atau bulanan yang diumumkan. [Dokumentasi](https://frankfurter.dev/) | Pemula |
| [USGS Earthquake Hazards](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php) | GeoJSON dengan `features`, `properties`, dan koordinat. Katalog historis juga menyediakan CSV. | Tanpa API key | Feed diperbarui tiap menit dan menyediakan jendela tetap seperti 24 jam, 7 hari, dan 30 hari. Katalog historis membatasi hasil hingga 20.000 kejadian per kueri. [Batas katalog](https://earthquake.usgs.gov/fdsnws/event/1/) | Pemula–menengah |
| [BMKG Prakiraan Cuaca Terbuka](https://data.bmkg.go.id/prakiraan-cuaca/) | JSON bertingkat per kelurahan/desa dengan kode `adm4`. Prakiraan tiap tiga jam untuk tiga hari. | Tanpa API key | Diperbarui dua kali sehari. Batas 60 permintaan per menit per IP. Atribusi BMKG wajib ditampilkan pada aplikasi atau laporan. [Ketentuan BMKG](https://data.bmkg.go.id/prakiraan-cuaca/) | Pemula–menengah |
| [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Parquet bulanan dan CSV referensi zona taksi | Tanpa akun atau API key untuk unduhan langsung | Terbit bulanan, biasanya dengan jeda dua bulan. Contoh Parquet Januari 2025 berukuran sekitar 59 MB. Jadwal harian cocok untuk mengecek rilis baru. [Unduhan resmi](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | Menengah |

## Mini project yang direkomendasikan — Cuaca Harian Jakarta

**Pertanyaan portofolio:** bagaimana suhu minimum, suhu maksimum, dan total presipitasi harian berubah di Jakarta selama 30 hari?

1. **Extract.** Jadwalkan DAG pada pukul 07.00 WIB (`0 7 * * *`, zona waktu `Asia/Jakarta`). Ambil tanggal `D` dari `data_interval_end` dalam zona waktu DAG. Panggil endpoint `/v1/archive` dengan `models=era5`, `timezone=Asia/Jakarta`, dan rentang inklusif `D-10` sampai `D-7`. Jeda tujuh hari memberi ruang untuk keterlambatan publikasi. Rentang yang tumpang tindih memberi kesempatan memuat ulang tanggal terbaru. Simpan respons mentah per run. [Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) · [Data interval Airflow](https://airflow.apache.org/docs/apache-airflow/stable/dag-run.html)
2. **Transform.** Ubah objek `daily` menjadi DataFrame, satu baris per tanggal untuk setiap lokasi. Gunakan ID lokasi tetap seperti `jakarta`. Periksa bahwa panjang array sama, tanggal sesuai rentang permintaan, dan pasangan lokasi-tanggal unik. Validasi suhu minimum ≤ maksimum dan `precipitation_sum` ≥ 0 untuk nilai yang tersedia. Pertahankan nilai yang belum tersedia sebagai null dan catat jumlahnya.
3. **Load.** Buat tabel `weather_daily` dengan `location_id` (`TEXT`), `weather_date` (`DATE`), `temp_min_c`, `temp_max_c`, `precipitation_mm`, dan `ingested_at` (`TIMESTAMPTZ`). Gunakan primary key `(location_id, weather_date)` dan `INSERT ... ON CONFLICT ... DO UPDATE` dalam satu transaksi. Jalankan ulang interval yang sama untuk memeriksa bahwa jumlah baris tetap. Simpan kredensial PostgreSQL di Airflow Connection. [Praktik terbaik Airflow](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html) · [PostgreSQL INSERT](https://www.postgresql.org/docs/current/sql-insert.html)
4. **Tunjukkan hasil.** Mulai dengan sampel 7 hari, lalu isi 30 hari yang sudah tersedia melalui backfill bertanggal. Sertakan grafik suhu dan presipitasi, ringkasan mingguan dari SQL, tangkapan layar DAG yang berhasil, dan hasil pengujian rerun. Cantumkan Open-Meteo dan ERA5 sebagai sumber pada grafik. [Dokumentasi dan referensi ERA5](https://open-meteo.com/en/docs/historical-weather-api)

Pisahkan task `extract → transform → load`. Kirim path dan metadata kecil lewat XCom. Simpan JSON dan hasil transformasi di direktori yang bisa diakses semua task, misalnya volume bersama untuk latihan lokal. Gunakan timeout dan retry dengan jeda untuk HTTP 429 atau 5xx. [XCom Airflow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)

## Alternatif mini project

### Riwayat kurs EUR ke IDR, USD, dan JPY — Frankfurter

Jalankan DAG setiap hari dan tarik ulang tujuh tanggal terakhir dengan parameter `from` dan `to`. Ubahlah `date` ke tanggal dan `rate` ke desimal, lalu lakukan upsert ke `fx_daily` dengan kunci `(rate_date, base, quote)` dan tipe PostgreSQL `NUMERIC` untuk kurs. Pakai tanggal dari respons sebagai tanggal kurs dan simpan waktu ekstraksi secara terpisah. Nilai gabungan bisa berubah setelah data tambahan masuk. Tandai tanggal yang tidak memiliki data baru dan perlihatkan tren kurs serta perubahan persentase terhadap nilai sebelumnya yang tersedia. [API Frankfurter](https://frankfurter.dev/) · [Metodologi kurs](https://frankfurter.dev/methodology/)

### Katalog revisi gempa — USGS

Tarik feed M4.5+ tujuh hari terakhir setiap hari. Normalisasi `features`, konversi `time` dan `updated` dari epoch milidetik ke UTC, dan pecah koordinat menjadi bujur, lintang, dan kedalaman. Gunakan ID kejadian sebagai primary key `earthquake_events`. Perbarui baris jika `source_updated_at` lebih baru agar pemrosesan ulang snapshot lama tidak menimpa revisi. Untuk backfill, pakai katalog dengan rentang bertanggal. Pecah rentang jika hasil mendekati batas 20.000 dan tangani batas interval yang tumpang tindih lewat ID. Tampilkan jumlah kejadian per hari UTC dan peta episenter. [Skema dan feed GeoJSON](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php) · [Katalog USGS](https://earthquake.usgs.gov/fdsnws/event/1/)

### Arsip perubahan prakiraan antarkelurahan — BMKG

Ambil snapshot harian untuk tiga kode `adm4` dan simpan JSON mentah. Ratakan daftar bertingkat `data[*].cuaca` menjadi satu baris per waktu prakiraan. Simpan `analysis_date` sebagai waktu terbit dan `utc_datetime` sebagai waktu yang diprakirakan. Pakai kunci `(adm4, issued_at_utc, forecast_at_utc)` di `weather_forecast_snapshots` agar versi prakiraan berbeda bisa dibandingkan untuk jam yang sama. Jika ingin menyimpan kedua siklus harian, cek dua kali sehari dan deduplikasi berdasarkan waktu terbit. Sajikan grafik perubahan prakiraan suhu antarrilis dan tampilkan atribusi BMKG. [Dokumentasi BMKG](https://data.bmkg.go.id/prakiraan-cuaca/) · [Contoh JSON resmi BMKG](https://github.com/infoBMKG/data-cuaca/blob/main/31.71.01.1001.json)

Endpoint langsung mengembalikan HTTP 403 saat diuji dari lingkungan ini pada 3 Desember 2026. Contoh JSON resmi berhasil diunduh dan bisa dipakai untuk mengembangkan transformasi sebelum menguji DAG dari lingkungan tempat pipeline akan dijalankan.

### Perjalanan taksi menurut hari dan borough — NYC TLC

Mulai dengan satu bulan Yellow Taxi. Baca kolom yang diperlukan melalui `pandas.read_parquet(..., engine="pyarrow", columns=[...])`, gabungkan `PULocationID` dengan `LocationID` pada CSV zona, dan agregasikan per tanggal penjemputan lokal serta borough. Simpan hasil di `taxi_daily_pickups` dan ganti baris untuk bulan tersebut dalam satu transaksi jika sumber diunduh ulang. Untuk otomatisasi, cek rilis baru sekali sehari dan catat bulan yang berhasil dimuat. Jika file periode berikutnya belum terbit, cek lagi pada run berikutnya. Tampilkan tren harian perjalanan dan pendapatan per borough. [Data, kamus kolom, dan jadwal rilis NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

## Sampel yang tersedia di repo

| Sampel | Isi | Sumber dan atribusi |
| --- | --- | --- |
| [Open-Meteo Jakarta (JSON)](../data/samples/open-meteo-jakarta-2025-01-01_07.json) | 7 tanggal, 1–7 Januari 2025 | Open-Meteo Historical Weather API, data reanalisis ERA5 dari Copernicus Climate Change Service. Data Open-Meteo menggunakan [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). [Sumber data](https://open-meteo.com/en/docs/historical-weather-api) |
| [Frankfurter (JSON)](../data/samples/frankfurter-eur-2025-01-01_07.json) | 21 kurs referensi gabungan dari EUR ke IDR, USD, dan JPY, 1–7 Januari 2025 | [Frankfurter v2](https://frankfurter.dev/) |
| [USGS (CSV)](../data/samples/usgs-earthquakes-2025-01-01.csv) | 60 kejadian M4+ dari katalog USGS pada 1 Januari 2025 UTC | U.S. Geological Survey. [Katalog](https://earthquake.usgs.gov/fdsnws/event/1/) · [Atribusi USGS](https://www.usgs.gov/information-policies-and-instructions/acknowledging-or-crediting-usgs) |

Jalankan contoh ini dari root repo dengan Pandas terpasang untuk melihat bentuk ketiga sampel.

```python
import json
from pathlib import Path

import pandas as pd

samples = Path("data/samples")
weather_payload = json.loads(
    (samples / "open-meteo-jakarta-2025-01-01_07.json").read_text(encoding="utf-8")
)
weather = pd.DataFrame(weather_payload["daily"]).assign(location_id="jakarta")
rates = pd.read_json(samples / "frankfurter-eur-2025-01-01_07.json", convert_dates=False)
quakes = pd.read_csv(samples / "usgs-earthquakes-2025-01-01.csv")

for name, frame in {"cuaca": weather, "kurs": rates, "gempa": quakes}.items():
    print(name, len(frame), frame.columns.tolist())
```

## Cara mengambil data dari sumber

Jalankan perintah yang sesuai dari root repo. Hasil unduhan disimpan di `data/raw/`, yang diabaikan oleh Git.

```bash
mkdir -p data/raw
```

**Open-Meteo dan Frankfurter.** Ganti rentang tanggal sesuai latihan. Ketiga sampel historis memakai parameter yang ditunjukkan di bagian ini.

```bash
curl -fsSL --max-time 30 \
  'https://archive-api.open-meteo.com/v1/archive?latitude=-6.20&longitude=106.85&start_date=2025-01-01&end_date=2025-01-07&daily=temperature_2m_min,temperature_2m_max,precipitation_sum&timezone=Asia%2FJakarta&models=era5' \
  -o data/raw/open-meteo-jakarta.json

curl -fsSL --max-time 30 \
  'https://api.frankfurter.dev/v2/rates?base=EUR&quotes=IDR,USD,JPY&from=2025-01-01&to=2025-01-07' \
  -o data/raw/frankfurter-eur.json
```

**USGS.** Gunakan GeoJSON untuk DAG harian. Perintah CSV mengambil data historis yang dipakai sebagai sampel. Pada pemrosesan, pertahankan kejadian dengan waktu sebelum `endtime` untuk interval harian setengah terbuka.

```bash
curl -fsSL --max-time 30 \
  'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_week.geojson' \
  -o data/raw/usgs-last-seven-days.geojson

curl -fsSL --max-time 30 \
  'https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=2025-01-01T00%3A00%3A00Z&endtime=2025-01-02T00%3A00%3A00Z&minmagnitude=4&eventtype=earthquake&catalog=us&orderby=time-asc' \
  -o data/raw/usgs-earthquakes-2025-01-01.csv
```

**BMKG.** Gunakan kode Kemayoran untuk mengambil prakiraan langsung. Contoh statis dari repo resmi berisi prakiraan Gambir dari Oktober 2025.

```bash
curl -fsSL --max-time 30 \
  'https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4=31.71.03.1001' \
  -o data/raw/bmkg-kemayoran.json

curl -fsSL --max-time 30 \
  'https://raw.githubusercontent.com/infoBMKG/data-cuaca/main/31.71.01.1001.json' \
  -o data/raw/bmkg-contoh-gambir.json
```

**NYC TLC.** Unduh satu file Parquet bulanan dan CSV zona untuk latihan join. Pilih bulan lain dari daftar rilis resmi jika diperlukan. [Daftar unduhan NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

```bash
curl -fsSL --max-time 300 \
  'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet' \
  -o data/raw/yellow_tripdata_2025-01.parquet

curl -fsSL --max-time 30 \
  'https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv' \
  -o data/raw/taxi_zone_lookup.csv
```
