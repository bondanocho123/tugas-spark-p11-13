"""Bagian B: rencana eksekusi kueri P1 (penyimpangan sensor siang dan malam).

Kueri yang sama dijalankan atas CSV dan Parquet.
Tambahkan --tahan agar Spark UI (http://localhost:4040) tetap terbuka.
"""
import sys

from pyspark.sql import functions as F

from umum import PARQUET, SUHU_VALID, baca_csv, buat_spark, daftar_stage, judul

spark = buat_spark("B-Rencana-Saya")


def kueri(df):
    """P1, sama dengan yang ada di a2_pertanyaan_saya.py."""
    valid = (df.filter(SUHU_VALID)
             .withColumn("periode", F.when(F.hour("waktu").between(6, 17), "siang").otherwise("malam")))
    sensor = valid.groupBy("lokasi", "id_sensor", "periode").agg(F.avg("suhu").alias("rs"))
    lokasi = valid.groupBy("lokasi", "periode").agg(F.avg("suhu").alias("rl"))
    return (sensor.join(F.broadcast(lokasi), ["lokasi", "periode"])
            .groupBy("lokasi", "id_sensor")
            .agg(F.round(F.max(F.when(F.col("periode") == "siang", F.col("rs") - F.col("rl"))), 3).alias("siang"),
                 F.round(F.max(F.when(F.col("periode") == "malam", F.col("rs") - F.col("rl"))), 3).alias("malam"))
            .withColumn("beda", F.round(F.col("siang") - F.col("malam"), 3)))


ringkasan, hasil = [], []
for nama, df in [("CSV", baca_csv(spark)), ("Parquet", spark.read.parquet(PARQUET))]:
    judul(f"{nama}: explain(True)")
    q = kueri(df)
    q.explain(True)

    lama = {s["stageId"] for s in daftar_stage(spark)}
    spark.sparkContext.setJobDescription(f"Kueri P1 atas {nama}")
    hasil.append(sorted(map(tuple, q.collect())))
    baru = [s for s in daftar_stage(spark) if s["stageId"] not in lama]
    judul(f"{nama}: stage yang benar-benar dijalankan")
    for s in sorted(baru, key=lambda s: s["stageId"]):
        print(f"stage {s['stageId']}: {s['numCompleteTasks']} task, input {s['inputBytes']:,} byte, "
              f"shuffle baca {s['shuffleReadBytes']:,}, shuffle tulis {s['shuffleWriteBytes']:,}")
    ringkasan.append((nama, len(baru), sum(s["inputBytes"] for s in baru)))

judul("Perbandingan")
for nama, n, b in ringkasan:
    print(f"{nama:<8} {n} stage   {b:>12,} byte dibaca")
print(f"Parquet membaca {ringkasan[0][2] / ringkasan[1][2]:.1f} kali lebih sedikit")
print(f"Hasil dari CSV dan Parquet identik: {hasil[0] == hasil[1]}")

if "--tahan" in sys.argv:
    input("\nBuka http://localhost:4040 > Stages. Tekan Enter untuk selesai...")
spark.stop()
