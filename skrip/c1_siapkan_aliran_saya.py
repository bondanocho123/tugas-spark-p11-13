"""Bagian C, langkah 1: potong data menjadi berkas per jam untuk dialirkan.

Dua keterlambatan sengaja dibuat, seolah jaringan greenhouse terputus:
  GH-C, 2 Sep 10:00-11:00 : terlambat 1 jam  (masih di dalam batas watermark)
  GH-D, 2 Sep 12:00-13:00 : terlambat 10 jam (sudah melewati batas watermark)
"""
import os
import shutil
from datetime import datetime, timedelta

import pyarrow.compute as pc
import pyarrow.parquet as pq

from umum import PARQUET

TUJUAN = "data/aliran"
TERLAMBAT = {("GH-C", datetime(2026, 9, 2, 10)): 1,
             ("GH-D", datetime(2026, 9, 2, 12)): 10}

shutil.rmtree(TUJUAN, ignore_errors=True)
os.makedirs(TUJUAN)

data = pq.read_table(PARQUET, columns=["waktu", "lokasi", "suhu", "cahaya"])
data = data.set_column(0, "waktu", data["waktu"].cast("timestamp[us]"))
jam_awal = pc.min(data["waktu"]).as_py()
n_jam = int((pc.max(data["waktu"]).as_py() - jam_awal).total_seconds() // 3600) + 1

# Jam TIBA = jam kejadian + keterlambatan
jam_ke = pc.divide(pc.subtract(data["waktu"].cast("int64"),
                               int((jam_awal - datetime(1970, 1, 1)).total_seconds() * 1e6)),
                   3_600_000_000)
for (lokasi, mulai), telat in TERLAMBAT.items():
    kena = pc.and_(pc.equal(data["lokasi"], lokasi),
                   pc.and_(pc.greater_equal(data["waktu"], mulai),
                           pc.less(data["waktu"], mulai + timedelta(hours=1))))
    jam_ke = pc.if_else(kena, pc.add(jam_ke, telat), jam_ke)
    print(f"{lokasi} {mulai}: {pc.sum(kena).as_py():,} baris ditunda {telat} jam")

for i in range(n_jam):
    berkas = f"{TUJUAN}/jam_{i:03d}.parquet"
    pq.write_table(data.filter(pc.equal(jam_ke, i)), berkas)
    # Spark mengurutkan berkas menurut waktu ubah; dibuat berjarak agar urutannya pasti
    os.utime(berkas, (1_800_000_000 + i, 1_800_000_000 + i))
print(f"{n_jam} berkas ditulis ke {TUJUAN}")
