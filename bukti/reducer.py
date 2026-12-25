#!/usr/bin/env python3
# Paket 4 - reducer/combiner: jumlahkan (total, kosong, minus999) per sensor
import sys
kunci = None; tot = ks = er = 0
for line in sys.stdin:
    k, a, b, c = line.rstrip('\n').split('\t')
    if k != kunci:
        if kunci is not None:
            print('%s\t%d\t%d\t%d' % (kunci, tot, ks, er))
        kunci, tot, ks, er = k, 0, 0, 0
    tot += int(a); ks += int(b); er += int(c)
if kunci is not None:
    print('%s\t%d\t%d\t%d' % (kunci, tot, ks, er))
