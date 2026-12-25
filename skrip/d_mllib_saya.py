"""Bagian D: regresi linear untuk menaksir suhu yang hilang atau bernilai -999.

Latih 1-3 September, uji 4 September (menurut waktu, tidak diacak).
"""
import math

from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from umum import PARQUET, SUHU_VALID, buat_spark, judul

BATAS = "2026-09-04"
spark = buat_spark("D-MLlib-Saya")

jam = F.hour("waktu") + F.minute("waktu") / 60
semua = (spark.read.parquet(PARQUET)
         .withColumn("blok", F.floor(jam * 6))          # blok 10 menit dalam sehari
         .withColumn("jam_sin", F.sin(2 * math.pi * jam / 24))
         .withColumn("jam_cos", F.cos(2 * math.pi * jam / 24)))
data = semua.filter(SUHU_VALID)
latih = data.filter(F.col("waktu") < BATAS)
uji = data.filter(F.col("waktu") >= BATAS)

judul("1. Pembagian data menurut waktu")
for nama, d in [("latih", latih), ("uji", uji)]:
    r = d.agg(F.count("*"), F.min("waktu"), F.max("waktu")).first()
    print(f"{nama:<6}{r[0]:>10,} baris, {r[1]} s.d. {r[2]}")

# Semua yang "dipelajari" berasal dari data LATIH saja, agar tidak ada kebocoran
rerata = latih.agg(F.avg("suhu")).first()[0]
per_blok = latih.groupBy("blok").agg(F.avg("suhu").alias("t_blok"))
offset = latih.groupBy("id_sensor").agg((F.avg("suhu") - rerata).alias("offset"))   # temuan P1


def lengkapi(d):
    return d.join(F.broadcast(per_blok), "blok").join(F.broadcast(offset), "id_sensor")


DASAR = ["jam_sin", "jam_cos", "cahaya", "kelembapan", "kelembapan_tanah"]


def latih_model(fitur, keluaran):
    return Pipeline(stages=[
        VectorAssembler(inputCols=fitur, outputCol=f"f_{keluaran}"),
        LinearRegression(featuresCol=f"f_{keluaran}", labelCol="suhu", predictionCol=keluaran),
    ]).fit(latih_siap)


latih_siap = lengkapi(latih).select("suhu", "offset", *DASAR).cache()
m1 = latih_model(DASAR, "t_model1")
m2 = latih_model(DASAR + ["offset"], "t_model2")

judul("2. Galat pada data uji, 4 September (derajat C)")
taksir = m2.transform(m1.transform(lengkapi(uji))).withColumn("t_rerata", F.lit(rerata))
nama = {"t_rerata": "Pembanding: tebak rata-rata", "t_blok": "Pembanding: rata-rata per 10 menit",
        "t_model1": "Regresi tanpa offset sensor", "t_model2": "Regresi dengan offset sensor"}
g = taksir.agg(*[F.sqrt(F.avg(F.pow(F.col("suhu") - F.col(k), 2))).alias("rmse_" + k) for k in nama],
               *[F.avg(F.abs(F.col("suhu") - F.col(k))).alias("mae_" + k) for k in nama]).first()
for k, n in nama.items():
    print(f"{n:<36} RMSE {g['rmse_' + k]:.3f}   MAE {g['mae_' + k]:.3f}")

judul("3. Koefisien regresi dengan offset sensor")
lr = m2.stages[-1]
for n, k in zip(DASAR + ["offset"], lr.coefficients):
    print(f"{n:<18}{k:+.5f}")
print(f"{'intersep':<18}{lr.intercept:+.5f}")

judul("4. Contoh: mengisi suhu yang rusak pada 4 September")
rusak = semua.filter(f"NOT ({SUHU_VALID}) OR suhu IS NULL").filter(F.col("waktu") >= BATAS)
isi = m2.transform(lengkapi(rusak))
print(f"Baris rusak yang diisi: {isi.count():,}")
(isi.select("waktu", "id_sensor", "suhu", F.round("t_model2", 2).alias("taksiran"))
    .orderBy("waktu", "id_sensor").show(5, truncate=False))

spark.stop()
