#!/usr/bin/env python3
# Paket 4 - mapper: keluarkan (id_sensor, 1, kosong?, minus999?) untuk tiap baris
import sys
for line in sys.stdin:
    p = line.strip().split(',')
    if len(p) < 7 or p[0] == 'waktu':        # lewati header / baris rusak
        continue
    suhu = p[3]
    kosong = 1 if suhu == '' else 0
    m999 = 0
    if not kosong:
        try:
            m999 = 1 if float(suhu) <= -999 else 0
        except ValueError:
            m999 = 1                          # teks aneh dihitung tidak wajar
    print('%s\t1\t%d\t%d' % (p[1], kosong, m999))
