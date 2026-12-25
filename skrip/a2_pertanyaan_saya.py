"""Bagian A2: tiga pertanyaan atas data sensor greenhouse.

Siang = pukul 06.00-17.59, malam = pukul 18.00-05.59.
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from umum import PARQUET, SUHU_VALID, buat_spark, judul

spark = buat_spark("A2-Pertanyaan-Saya")
semua = spark.read.parquet(PARQUET)
valid = (semua.filter(SUHU_VALID)
         .withColumn("periode", F.when(F.hour("waktu").between(6, 17), "siang").otherwise("malam")))

# ----------------------------------------------------------------------
judul("P1. Apakah penyimpangan sensor dari lokasinya sama besar pada siang dan malam?")
sensor = (valid.groupBy("lokasi", "id_sensor", "periode").agg(F.avg("suhu").alias("rs")))
lokasi = (valid.groupBy("lokasi", "periode").agg(F.avg("suhu").alias("rl")))
p1 = (sensor.join(F.broadcast(lokasi), ["lokasi", "periode"])
      .groupBy("lokasi", "id_sensor")
      .agg(F.round(F.max(F.when(F.col("periode") == "siang", F.col("rs") - F.col("rl"))), 3).alias("siang"),
           F.round(F.max(F.when(F.col("periode") == "malam", F.col("rs") - F.col("rl"))), 3).alias("malam"))
      .withColumn("beda", F.round(F.col("siang") - F.col("malam"), 3)))
p1.orderBy(F.desc(F.abs(F.col("siang") + F.col("malam")))).show(10)
p1.agg(F.count("*").alias("sensor"),
       F.round(F.avg(F.abs("beda")), 3).alias("rerata_beda_mutlak"),
       F.round(F.max(F.abs("beda")), 3).alias("beda_mutlak_terbesar"),
       F.round(F.corr("siang", "malam"), 4).alias("korelasi_siang_malam")).show()

valid.createOrReplaceTempView("sensor")
p1_sql = spark.sql("""
    WITH s AS (SELECT lokasi, id_sensor, periode, AVG(suhu) AS rs
               FROM sensor GROUP BY lokasi, id_sensor, periode),
         l AS (SELECT lokasi, periode, AVG(suhu) AS rl
               FROM sensor GROUP BY lokasi, periode),
         g AS (SELECT s.lokasi, s.id_sensor,
                      ROUND(MAX(CASE WHEN s.periode = 'siang' THEN rs - rl END), 3) AS siang,
                      ROUND(MAX(CASE WHEN s.periode = 'malam' THEN rs - rl END), 3) AS malam
               FROM s JOIN l ON s.lokasi = l.lokasi AND s.periode = l.periode
               GROUP BY s.lokasi, s.id_sensor)
    SELECT lokasi, id_sensor, siang, malam, ROUND(siang - malam, 3) AS beda FROM g
""")
a, b = sorted(map(tuple, p1.collect())), sorted(map(tuple, p1_sql.collect()))
print(f"Baris hasil API: {len(a)}, SQL: {len(b)}, identik: {a == b}")

# ----------------------------------------------------------------------
judul("P2. Seberapa erat hubungan suhu dan cahaya pada siang hari?")
valid.groupBy("periode").agg(F.count("*").alias("n"),
                             F.round(F.corr("suhu", "cahaya"), 4).alias("korelasi")).show()
siang = valid.filter("periode = 'siang'")
siang.groupBy("lokasi").agg(F.round(F.corr("suhu", "cahaya"), 4).alias("korelasi_siang")
                            ).orderBy("lokasi").show()
# Buang pola harian: bandingkan tiap sensor dengan rata-rata semua sensor pada detik yang sama
w = Window.partitionBy("waktu")
print("Korelasi siang setelah pola harian dibuang:")
(siang.withColumn("d_suhu", F.col("suhu") - F.avg("suhu").over(w))
      .withColumn("d_cahaya", F.col("cahaya") - F.avg("cahaya").over(w))
      .agg(F.round(F.corr("d_suhu", "d_cahaya"), 4).alias("korelasi")).show())

# ----------------------------------------------------------------------
judul("P3. Apakah data rusak muncul beruntun pada satu sensor, atau sporadis?")
urut = Window.partitionBy("id_sensor").orderBy("waktu")
tanda = (semua.withColumn("rusak", F.expr(f"CASE WHEN {SUHU_VALID} THEN 0 ELSE 1 END"))
         .withColumn("sebelum", F.lag("rusak", 1, 0).over(urut))
         .withColumn("no", F.row_number().over(urut)))
# Baris rusak yang berurutan punya nilai (no - urutan di antara yang rusak) yang sama
runtun = (tanda.filter("rusak = 1")
          .withColumn("grup", F.col("no") - F.row_number().over(urut))
          .groupBy("id_sensor", "grup").agg(F.count("*").alias("panjang")))
runtun.groupBy("panjang").agg(F.count("*").alias("jumlah_kejadian")).orderBy("panjang").show()

r = tanda.agg(F.count("*").alias("n"), F.sum("rusak").alias("rusak"),
              F.sum(F.col("rusak") * F.col("sebelum")).alias("pasangan"),
              F.countDistinct("id_sensor").alias("sensor")).first()
p = r.rusak / r.n
print(f"Peluang rusak secara umum            : {100 * p:.3f} %")
print(f"Peluang rusak bila sebelumnya rusak  : {100 * r.pasangan / r.rusak:.3f} %")
print(f"Pasangan rusak beruntun: {r.pasangan}, perkiraan bila acak: {(r.n - r.sensor) * p * p:.1f}")

spark.stop()
