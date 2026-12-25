# Spark 4.3.0 + Java 21, sama dengan versi yang dipakai di slide pertemuan 11
FROM apache/spark:4.3.0-java21-python3

USER root
# numpy dibutuhkan MLlib (bagian D); pandas/pyarrow untuk bagian C; matplotlib untuk grafik
RUN pip3 install --no-cache-dir numpy pandas pyarrow matplotlib

# Pengguna dengan UID 1000 agar berkas hasil tetap milik Anda di WSL
RUN id -nu 1000 >/dev/null 2>&1 || useradd -m -u 1000 -s /bin/bash mahasiswa
# Agar skrip bisa dijalankan dengan "python3 skrip/...", tanpa spark-submit
RUN ln -s /opt/spark/python/lib/py4j-*-src.zip /opt/spark/python/lib/py4j.zip
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j.zip \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/spark/bin:${PATH}

USER 1000
WORKDIR /kerja
