# Tugas Blok Pertemuan 11–13: Spark

Pemrosesan dan analisis data skala besar dengan Spark, mata kuliah Pengelolaan Data Berskala Besar (261030607), Universitas Paramadina.

**Bondan Prakoso, 123103156**

Data: sensor greenhouse sintetis dari paket UTS, 4.032.960 baris, 120 sensor, 5 lokasi, 1–4 September 2026.

## Isi

| Bagian laporan | Skrip | Isi |
|---|---|---|
| A1 | `skrip/a1_skema.py` | Skema eksplisit, jumlah null, CSV ke Parquet |
| A2 | `skrip/a2_pertanyaan_saya.py` | Tiga pertanyaan, DataFrame API dan SQL |
| B | `skrip/b_rencana_saya.py` | Rencana eksekusi, stage, byte yang dibaca |
| C | `skrip/c1_siapkan_aliran_saya.py`, `skrip/c2_streaming_saya.py` | Structured Streaming, window, watermark |
| D | `skrip/d_mllib_saya.py` | Regresi linear untuk menaksir suhu yang rusak |
| E | `skrip/e1_perbandingan_saya.py`, `skrip/e2_temuan_saya.py` | Perbandingan dengan MapReduce, Hive, dan RDD; angka temuan |

`skrip/umum.py` berisi skema dan pengaturan Spark yang dipakai semua skrip. `skrip/buat_sensor_csv.py` adalah pembuat data dari paket UTS dosen.

Folder `bukti/` berisi keluaran lengkap bagian B (`hasil_b.txt`) serta kode, hasil, dan log MapReduce dan Hive dari UTS yang dibaca oleh `e1_perbandingan_saya.py`.

## Cara menjalankan

Perlu Docker. Dari folder ini:

```bash
cp .env.example .env          # lalu isi IDENTITAS, tanpa spasi
mkdir -p data
python3 skrip/buat_sensor_csv.py --sensor 120 --ukuran-mb 200 --seed 04 --output data/sensor.csv
docker compose up -d --build
docker exec -it spark-tugas bash
```

Data tidak disimpan di repositori karena berukuran 210 MB. Perintah di atas menghasilkan berkas yang sama persis (MD5 `2a8a62198672268d73b362e714e18c8f`).

Di dalam container, jalankan berurutan. `a1_skema.py` harus lebih dulu karena membuat Parquet yang dipakai skrip lain.

```bash
python3 skrip/a1_skema.py
python3 skrip/a2_pertanyaan_saya.py
python3 skrip/b_rencana_saya.py | tee data/hasil_b.txt
python3 skrip/c1_siapkan_aliran_saya.py
python3 skrip/c2_streaming_saya.py
python3 skrip/d_mllib_saya.py
python3 skrip/e1_perbandingan_saya.py
python3 skrip/e2_temuan_saya.py
```

Waktu di bagian E berbeda-beda di tiap komputer dan tiap kali dijalankan.

## Bantuan AI

Skrip dan draf penjelasan dibuat dengan bantuan AI (Claude). Rinciannya ada di lampiran laporan.
