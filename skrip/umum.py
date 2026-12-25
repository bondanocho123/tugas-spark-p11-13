"""Skema, lokasi data, dan SparkSession yang dipakai semua skrip."""
import json
import os
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType, TimestampType)

CSV = "data/sensor.csv"
PARQUET = "data/sensor_parquet"

SKEMA = StructType([
    StructField("waktu", TimestampType(), True),
    StructField("id_sensor", StringType(), True),
    StructField("lokasi", StringType(), True),
    StructField("suhu", DoubleType(), True),
    StructField("kelembapan", DoubleType(), True),
    StructField("cahaya", IntegerType(), True),
    StructField("kelembapan_tanah", DoubleType(), True),
])

# Baris yang suhunya layak dianalisis: tidak kosong dan bukan kode error -999
SUHU_VALID = "suhu IS NOT NULL AND suhu > -900"


def buat_spark(nama):
    spark = (SparkSession.builder
             .master("local[4]")
             .appName(nama)
             .config("spark.driver.memory", "3g")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             # Tanpa baris ini, kolom Input di Spark UI TIDAK menghitung sebagian besar
             # pembacaan Parquet (vectored I/O), sehingga angka bagian B terlalu kecil.
             .config("spark.hadoop.parquet.hadoop.vectored.io.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def baca_csv(spark):
    return spark.read.csv(CSV, header=True, schema=SKEMA)


def judul(teks):
    print(f"\n{'=' * 70}\n{teks}\n{'=' * 70}")


def ukuran(path):
    """Ukuran berkas, atau total isi folder, dalam byte."""
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(a, f)) for a, _, fs in os.walk(path) for f in fs)


def daftar_stage(spark):
    """Semua stage yang SUDAH dijalankan, dari REST API milik Spark UI."""
    sc = spark.sparkContext
    port = sc.uiWebUrl.rsplit(":", 1)[1]
    url = f"http://localhost:{port}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    return json.load(urllib.request.urlopen(url))
