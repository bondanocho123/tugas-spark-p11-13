USE uts;

-- KUERI 1: agregasi yang sama dengan MapReduce (10 sensor paling bermasalah)
SELECT id_sensor, total, kosong, minus999, kosong + minus999 AS total_masalah,
       ROUND((kosong + minus999) / total * 100, 3) AS persen
FROM (
  SELECT id_sensor, COUNT(*) AS total,
         SUM(IF(suhu IS NULL, 1, 0)) AS kosong,
         SUM(IF(suhu <= -999, 1, 0)) AS minus999
  FROM sensor_raw GROUP BY id_sensor
) t
ORDER BY total_masalah DESC, id_sensor
LIMIT 10;

-- Total keseluruhan (cocokkan dengan Tugas 1 dan MapReduce)
SELECT COUNT(*) AS total, SUM(IF(suhu IS NULL,1,0)) AS kosong,
       SUM(IF(suhu <= -999,1,0)) AS minus999
FROM sensor_raw;

-- KUERI 2: memanfaatkan partisi (hanya 1 tanggal dibaca)
EXPLAIN DEPENDENCY
SELECT id_sensor, SUM(IF(suhu IS NULL OR suhu <= -999,1,0)) AS masalah
FROM sensor_part WHERE tanggal = '2026-09-02' GROUP BY id_sensor;

SELECT id_sensor, SUM(IF(suhu IS NULL OR suhu <= -999,1,0)) AS masalah
FROM sensor_part WHERE tanggal = '2026-09-02'
GROUP BY id_sensor ORDER BY masalah DESC, id_sensor LIMIT 10;

-- KUERI 3: JOIN - persen masalah tiap sensor dibanding rata-rata lokasinya
WITH s AS (
  SELECT id_sensor, lokasi, COUNT(*) AS n,
         SUM(IF(suhu IS NULL OR suhu <= -999,1,0)) AS bad
  FROM sensor_raw GROUP BY id_sensor, lokasi),
l AS (
  SELECT lokasi, SUM(IF(suhu IS NULL OR suhu <= -999,1,0)) / COUNT(*) * 100 AS pct_lok
  FROM sensor_raw GROUP BY lokasi)
SELECT s.id_sensor, s.lokasi, s.bad,
       ROUND(s.bad / s.n * 100, 3) AS pct_sensor,
       ROUND(l.pct_lok, 3) AS pct_lokasi,
       ROUND(s.bad / s.n * 100 - l.pct_lok, 3) AS selisih
FROM s JOIN l ON s.lokasi = l.lokasi
ORDER BY pct_sensor DESC
LIMIT 10;
