"""Bagian C: P2 (hubungan suhu dan cahaya pada siang hari) sebagai Structured Streaming.

Jalankan c1_siapkan_aliran_saya.py lebih dulu.
"""
import shutil

from pyspark.sql import functions as F

from umum import PARQUET, SUHU_VALID, buat_spark, judul

ALIRAN = "data/aliran"
CEK = "data/checkpoint_c"
DIIKUTI = ("GH-A", "2026-09-01")       # siang yang diikuti perubahannya

spark = buat_spark("C-Streaming-Saya")
shutil.rmtree(CEK, ignore_errors=True)     # mulai dari nol setiap kali dijalankan


def p2(df):
    """Korelasi suhu dan cahaya per lokasi, satu jendela 12 jam (06.00-18.00) per hari."""
    return (df.filter(SUHU_VALID).filter(F.hour("waktu").between(6, 17))
            .groupBy("lokasi", F.window("waktu", "12 hours", startTime="6 hours").alias("j"))
            .agg(F.count("*").alias("n"), F.round(F.corr("suhu", "cahaya"), 4).alias("korelasi"))
            .select("lokasi", F.to_date("j.start").cast("string").alias("tanggal"), "n", "korelasi"))


hasil = {}      # keadaan terakhir tiap (lokasi, tanggal)


def terima(df, nomor):
    for r in df.collect():
        hasil[(r.lokasi, r.tanggal)] = (r.n, r.korelasi)
        if (r.lokasi, r.tanggal) == DIIKUTI:
            print(f"batch {nomor:>2}: {r.lokasi} siang {r.tanggal}  n={r.n:>6,}  korelasi={r.korelasi}")


judul(f"1. Hasil sementara {DIIKUTI} berubah dari batch ke batch")
aliran = (spark.readStream.schema(spark.read.parquet(ALIRAN).schema)
          .option("maxFilesPerTrigger", 1)      # satu berkas (satu jam data) per batch
          .parquet(ALIRAN)
          .withWatermark("waktu", "2 hours"))
q = (p2(aliran).writeStream.outputMode("update")
     .foreachBatch(terima)
     .option("checkpointLocation", CEK)
     .trigger(availableNow=True).start())
q.awaitTermination()

judul("2. Data yang dibuang karena melewati watermark")
for p in q.recentProgress:
    buang = sum(s["numRowsDroppedByWatermark"] for s in p["stateOperators"])
    if buang:
        print(f"batch {p['batchId']}: watermark {p['eventTime'].get('watermark')}, "
              f"numRowsDroppedByWatermark = {buang} (baris ringkasan, bukan baris data)")

judul("3. Batch (bagian A) dibandingkan dengan stream")
batch = {(r.lokasi, r.tanggal): (r.n, r.korelasi) for r in p2(spark.read.parquet(PARQUET)).collect()}
print(f"{'lokasi':<7}{'tanggal':<12}{'n batch':>9}{'n stream':>10}{'r batch':>9}{'r stream':>10}")
for k in sorted(batch):
    (nb, rb), (ns, rs) = batch[k], hasil.get(k, (0, None))
    print(f"{k[0]:<7}{k[1]:<12}{nb:>9,}{ns:>10,}{rb!s:>9}{rs!s:>10}"
          + ("" if batch[k] == (ns, rs) else f"   <- BEDA, {nb - ns:,} baris hilang"))
sama = sum(batch[k] == hasil.get(k) for k in batch)
print(f"Sama persis: {sama} dari {len(batch)}")

spark.stop()
