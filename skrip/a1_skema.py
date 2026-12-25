"""Bagian A1: skema eksplisit, jumlah null, dan CSV -> Parquet."""
from pyspark.sql import functions as F

from umum import CSV, PARQUET, baca_csv, buat_spark, judul, ukuran

spark = buat_spark("A1-Skema")
df = baca_csv(spark)

judul("1. Skema")
df.printSchema()

judul("2. Jumlah baris dan null tiap kolom")
print(f"Jumlah baris: {df.count():,}")
df.select([F.count(F.when(F.col(k).isNull(), 1)).alias(k) for k in df.columns]).show()

judul("3. Nilai tidak wajar yang TIDAK terlihat sebagai null")
df.select("suhu", "kelembapan", "cahaya", "kelembapan_tanah").summary("min", "max").show()
print(f"Baris dengan suhu <= -900: {df.filter('suhu <= -900').count():,}")

judul("4. Simpan sebagai Parquet")
df.write.mode("overwrite").parquet(PARQUET)
b_csv, b_par = ukuran(CSV), ukuran(PARQUET)
print(f"CSV     : {b_csv:>12,} byte")
print(f"Parquet : {b_par:>12,} byte  ({b_csv / b_par:.1f} kali lebih kecil)")
print(f"Jumlah baris Parquet: {spark.read.parquet(PARQUET).count():,}")

spark.stop()
