"""Bagian E: satu pertanyaan, dijawab dengan MapReduce, Hive, RDD, dan DataFrame.

Pertanyaan (sama dengan UTS): untuk tiap sensor, berapa total baris, berapa
suhu yang kosong, dan berapa yang -999?

MapReduce dan Hive TIDAK dijalankan ulang; waktunya dibaca dari log UTS di
folder bukti/. RDD dan DataFrame diukur langsung di sini.
"""
import inspect
import re
import statistics
import time
from datetime import datetime

from pyspark.sql import functions as F

from umum import CSV, PARQUET, baca_csv, buat_spark, daftar_stage, judul

ULANG = 3
spark = buat_spark("E-Perbandingan-Saya")
sc = spark.sparkContext


def cara_rdd():
    mentah = sc.textFile(CSV)
    kepala = mentah.first()
    return (mentah.filter(lambda b: b != kepala)
            .map(lambda b: b.split(","))
            .map(lambda k: (k[1], (1, int(k[3] == ""), int(k[3] != "" and float(k[3]) <= -999))))
            .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
            .map(lambda x: (x[0], *x[1]))
            .collect())


def ringkas(df):
    return (df.groupBy("id_sensor")
            .agg(F.count("*"), F.count_if(F.isnull("suhu")), F.count_if(F.col("suhu") <= -999))
            .collect())


def cara_df_csv():
    return ringkas(baca_csv(spark))


def cara_df_parquet():
    return ringkas(spark.read.parquet(PARQUET))


def baris_kode(teks):
    """Baris yang bukan kosong dan bukan komentar."""
    return sum(1 for b in teks.splitlines() if b.strip() and not b.strip().startswith(("#", "--")))


def isi(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


# --- MapReduce dan Hive: waktu dari log UTS
log_mr = isi("bukti/log_mr.txt")


def jam_mr(pola):
    b = next(x for x in log_mr.splitlines() if re.search(pola, x))
    return datetime.strptime(b[:23], "%Y-%m-%d %H:%M:%S,%f")


t_mr = (jam_mr("completed successfully") - jam_mr("Running job")).total_seconds()
byte_mr = int(re.search(r"Bytes Read=(\d+)", log_mr).group(1))
cap = [datetime.fromisoformat(b[:26]) for b in isi("bukti/log_hive_kueri1.txt").splitlines()]
t_hive = (cap[-1] - cap[0]).total_seconds()
kueri1 = isi("bukti/02_kueri.sql").split("-- KUERI 1")[1].split(";")[0].split("\n", 1)[1]

# --- RDD dan DataFrame: satu putaran pemanasan (tidak dihitung), lalu diukur ULANG kali
CARA = {"RDD (CSV)": cara_rdd, "DataFrame (CSV)": cara_df_csv, "DataFrame (Parquet)": cara_df_parquet}
waktu = {n: [] for n in CARA}
hasil, masuk = {}, {}
for putaran in range(ULANG + 1):
    for n, f in CARA.items():
        lama = {s["stageId"] for s in daftar_stage(spark)} if putaran == ULANG else set()
        t = time.perf_counter()
        hasil[n] = sorted(tuple(r) for r in f())
        if putaran:
            waktu[n].append(time.perf_counter() - t)
        if putaran == ULANG:
            time.sleep(1)
            masuk[n] = sum(s["inputBytes"] for s in daftar_stage(spark) if s["stageId"] not in lama)

judul("1. Apakah hasilnya sama? (120 sensor x total, kosong, -999)")
mr = sorted((k, int(a), int(b), int(c)) for k, a, b, c in
            (x.split("\t") for x in isi("bukti/hasil_mr.tsv").splitlines()))
print(f"MapReduce UTS: {len(mr)} sensor, {sum(r[1] for r in mr):,} baris, "
      f"{sum(r[2] for r in mr):,} kosong, {sum(r[3] for r in mr):,} bernilai -999")
for n in CARA:
    print(f"{n:<22} sama persis dengan MapReduce: {hasil[n] == mr}")

judul("2. Waktu, byte dibaca, dan panjang kode")
kode = {"RDD (CSV)": inspect.getsource(cara_rdd),
        "DataFrame (CSV)": inspect.getsource(ringkas) + inspect.getsource(cara_df_csv),
        "DataFrame (Parquet)": inspect.getsource(ringkas) + inspect.getsource(cara_df_parquet)}
print(f"{'Cara':<22}{'Detik':>8}{'Byte dibaca':>16}{'Baris kode':>12}")
print(f"{'MapReduce (log UTS)':<22}{t_mr:>8.2f}{byte_mr:>16,}"
      f"{baris_kode(isi('bukti/mapper.py')) + baris_kode(isi('bukti/reducer.py')):>12}")
print(f"{'Hive (log UTS)':<22}{t_hive:>8.2f}{'-':>16}{baris_kode(kueri1):>12}")
for n in CARA:
    print(f"{n:<22}{statistics.median(waktu[n]):>8.2f}{masuk[n]:>16,}{baris_kode(kode[n]):>12}")
print(f"\nRDD dan DataFrame: median {ULANG} kali. Rincian detik:")
for n in CARA:
    print(f"  {n:<22}" + "  ".join(f"{w:.2f}" for w in waktu[n]))

spark.stop()
