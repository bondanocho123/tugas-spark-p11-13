"""Bagian E: angka pendukung untuk temuan dan saran.

1. Sensor mana yang penyimpangannya besar (dasar saran kalibrasi)?
2. Apakah regresi bagian D masih menang bila pembandingnya juga diberi offset?
"""
import math

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from umum import PARQUET, SUHU_VALID, buat_spark, judul

BATAS = "2026-09-04"
spark = buat_spark("E-Temuan-Saya")
jam = F.hour("waktu") + F.minute("waktu") / 60
data = (spark.read.parquet(PARQUET).filter(SUHU_VALID)
        .withColumn("blok", F.floor(jam * 6))
        .withColumn("jam_sin", F.sin(2 * math.pi * jam / 24))
        .withColumn("jam_cos", F.cos(2 * math.pi * jam / 24)))
latih, uji = data.filter(F.col("waktu") < BATAS), data.filter(F.col("waktu") >= BATAS)

# Semuanya dihitung dari data latih saja, sama seperti bagian D
rerata = latih.agg(F.avg("suhu")).first()[0]
per_blok = latih.groupBy("blok").agg(F.avg("suhu").alias("t_blok"))
offset = latih.groupBy("id_sensor").agg((F.avg("suhu") - rerata).alias("offset")).cache()

judul("1. Penyimpangan tetap tiap sensor (1-3 September)")
r = offset.agg(F.count("*"), F.min("offset"), F.max("offset"), F.stddev("offset")).first()
print(f"{r[0]} sensor, dari {r[1]:+.3f} sampai {r[2]:+.3f} C, simpangan baku {r[3]:.3f} C")
for b in (0.5, 0.8, 1.0):
    print(f"  menyimpang lebih dari {b} C: {offset.filter(F.abs('offset') > b).count()} sensor")
offset.orderBy(F.desc(F.abs("offset"))).select("id_sensor", F.round("offset", 3).alias("offset")).show(10)

judul("2. Galat pada 4 September bila pembanding juga memakai offset")


def lengkapi(d):
    return d.join(F.broadcast(per_blok), "blok").join(F.broadcast(offset), "id_sensor")


FITUR = ["jam_sin", "jam_cos", "cahaya", "kelembapan", "kelembapan_tanah", "offset"]
va = VectorAssembler(inputCols=FITUR, outputCol="fitur")
model = LinearRegression(featuresCol="fitur", labelCol="suhu", predictionCol="t_model").fit(
    va.transform(lengkapi(latih)).select("fitur", "suhu").cache())
t = model.transform(va.transform(lengkapi(uji))).withColumn("t_blok_offset", F.expr("t_blok + offset"))
for k, n in [("t_blok", "Rata-rata per 10 menit"), ("t_blok_offset", "Rata-rata per 10 menit + offset"),
             ("t_model", "Regresi dengan offset (bagian D)")]:
    g = t.agg(F.sqrt(F.avg(F.pow(F.col("suhu") - F.col(k), 2))), F.avg(F.abs(F.col("suhu") - F.col(k)))).first()
    print(f"{n:<36} RMSE {g[0]:.3f}   MAE {g[1]:.3f}")

spark.stop()
