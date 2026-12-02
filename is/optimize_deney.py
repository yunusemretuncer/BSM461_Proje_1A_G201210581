# -*- coding: utf-8 -*-
"""KÜÇÜK DOSYA DENEYİ (Z4) — Delta tablosunda OPTIMIZE öncesi / sonrası dosya sayısı ve sorgu süresi.

  docker compose exec spark spark-submit is/optimize_deney.py
"""
import os
from pyspark.sql import SparkSession, functions as F
import haber_ortak as o

spark = SparkSession.builder.appName("optimize-deney").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
TEKRAR = 3


def detay():
    r = spark.sql(f"DESCRIBE DETAIL delta.`{o.TABLO}`").select("numFiles", "sizeInBytes").first()
    return r["numFiles"], r["sizeInBytes"]


def sorgu():
    # T2'nin çekirdeği: saat × konu sayımı, bütün tablo
    (spark.read.format("delta").load(o.TABLO).groupBy("tarih_tr", "saat_tr", "konu").count()
     .write.format("noop").mode("overwrite").save())


once_dosya, once_bayt = detay()
s_once = o.sure(sorgu, TEKRAR)
spark.sql(f"OPTIMIZE delta.`{o.TABLO}`").show(truncate=False)
sonra_dosya, sonra_bayt = detay()
s_sonra = o.sure(sorgu, TEKRAR)
o.olcum_yaz([
    ("Z4", "Delta dosya sayısı / ortalama boyut (OPTIMIZE öncesi)",
     f"{once_dosya} / {round(once_bayt / once_dosya / 2**20, 2)}", "adet / MiB", 1, "tablolar/haber"),
    ("Z4", "Delta dosya sayısı / ortalama boyut (OPTIMIZE sonrası)",
     f"{sonra_dosya} / {round(sonra_bayt / sonra_dosya / 2**20, 2)}", "adet / MiB", 1, "tablolar/haber"),
    ("Z4", "saat × konu sorgusu (OPTIMIZE öncesi)", round(sum(s_once) / TEKRAR, 3), "s", TEKRAR, f"tek tek: {s_once}"),
    ("Z4", "saat × konu sorgusu (OPTIMIZE sonrası)", round(sum(s_sonra) / TEKRAR, 3), "s", TEKRAR, f"tek tek: {s_sonra}"),
])
spark.stop()
