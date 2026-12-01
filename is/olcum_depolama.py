# -*- coding: utf-8 -*-
"""DEPOLAMA ÖLÇÜMLERİ — Z2 (dosya biçimi), Z4 (nesne deposu / dosya düzeni), Z3 (bölüm anahtarı), Z10 (kirli veri).

  docker compose exec spark spark-submit is/olcum_depolama.py

Bütün sayılar kanit/olcumler.csv'ye ve ekrana yazılır. Her süre ölçümü 3 kez tekrarlanır.
"""
import argparse, json, os
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from haber_ortak import (KOK, HAM, ALANLAR, ZORUNLU, ham_oku, temizle, sure, olcum_yaz, dizin_ozeti,
                         plan_metni, KANIT, csv_yaz)

TEKRAR = 3
ap = argparse.ArgumentParser()
ap.add_argument("--bolum", default="hepsi", choices=["hepsi", "z3"])
bolum = ap.parse_args().bolum
spark = SparkSession.builder.appName("olcum-depolama").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ham = ham_oku(spark)
temiz, karantina = temizle(ham)
if bolum == "hepsi":
    # ── 1. Ham veri: JSON satırları ────────────────────────────────────────────
    ham = ham_oku(spark)
    satir = ham.count()
    dosya, bayt = dizin_ozeti(spark, HAM)
    olcum_yaz([
        ("Z1/Z2", "ham JSON satır sayısı", satir, "satır", 1, "s3://ham/haber, 14 gün"),
        ("Z1/Z2", "ham JSON toplam boyut", bayt, "bayt", 1, f"{dosya} dosya"),
        ("Z1", "olay başına ortalama boyut (JSON)", round(bayt / satir, 1), "bayt/olay", 1, "toplam bayt ÷ satır"),
        ("Z4", "ham dosya sayısı / ortalama dosya boyutu", f"{dosya} / {round(bayt / max(dosya, 1) / 2**20, 1)}",
         "adet / MiB", 1, "üretici her gün için tek dosya yazar"),
    ])

    # ── 2. Kirli veri (Z10): ham metin üzerinde — eksik alan mı, boş değer mi? ──
    metin = spark.read.text(HAM)
    satirlar = [("Z10", "ham satır (metin)", metin.count(), "satır", 1, "")]
    for a in ALANLAR:
        yok = metin.filter(~F.col("value").contains(f'"{a}":')).count()
        bos = metin.filter(F.col("value").contains(f'"{a}": null')).count()
        satirlar.append(("Z10", f"eksik alan: {a}", yok, "satır", 1, "anahtar hiç yok"))
        satirlar.append(("Z10", f"boş değer: {a}", bos, "satır", 1, "anahtar var, değer null"))
    birebir_tekrar = satir - ham.dropDuplicates(ALANLAR).count()
    id_tekrar = ham.filter(F.col("haber_id").isNotNull()).groupBy("haber_id").count().filter("count > 1") \
                   .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0]
    temiz, karantina = temizle(ham)
    n_temiz, n_kar = temiz.count(), karantina.count()
    satirlar += [
        ("Z10", "birebir tekrar eden satır", birebir_tekrar, "satır", 1, "dropDuplicates(tüm alanlar) ile atılan"),
        ("Z10", "haber_id tekrarı", id_tekrar, "satır", 1, "aynı haber_id ikinci+ kez"),
        ("Z10", "karantinaya giden (zorunlu alan boş)", n_kar, "satır", 1, "zorunlu: " + ",".join(ZORUNLU)),
        ("Z10", "temiz satır", n_temiz, "satır", 1, "tekrarsız ve zorunlu alanları dolu"),
    ]
    olcum_yaz(satirlar)

    # ── 3. Dosya biçimi (Z2): JSON ↔ Parquet, üç kodek ───────────────────────────
    # Aynı sorgu: "ekonomi kategorisinde kaynak başına haber sayısı" — 6 sütundan 2'si, seçici bir filtre.
    def sorgu(df):
        return df.filter(F.col("kategori") == "ekonomi").groupBy("kaynak").count()

    def calistir(df):
        sorgu(df).write.format("noop").mode("overwrite").save()   # bütün sonucu üretir, hiçbir yere yazmaz

    json_df = spark.read.schema(ham.schema).json(HAM)
    s = sure(lambda: calistir(json_df), TEKRAR)
    olcum_yaz([("Z2", "sorgu süresi JSON", sum(s) / len(s), "s", TEKRAR, f"tek tek: {s}")])

    # Temizlenmemiş ham satırları yazıyoruz ki iki biçim AYNI veriyi tutsun.
    yazilacak = ham.withColumn("tarih", F.to_date(F.to_timestamp("olay_zamani")))
    for kodek in ["snappy", "zstd", "gzip"]:
        hedef = f"{KOK}islenmis/bicim/{kodek}/"
        w = sure(lambda: yazilacak.write.mode("overwrite").option("compression", kodek)
                                   .partitionBy("tarih").parquet(hedef), 1)
        adet, boyut = dizin_ozeti(spark, hedef)
        pq = spark.read.parquet(hedef)
        s = sure(lambda: calistir(pq), TEKRAR)
        olcum_yaz([
            ("Z2", f"Parquet {kodek} boyut", boyut, "bayt", 1, f"{adet} dosya · JSON'un %{100*boyut/bayt:.1f}'i"),
            ("Z2", f"Parquet {kodek} yazma süresi", w[0], "s", 1, "3 M satır, tarih'e göre bölümlü"),
            ("Z2", f"sorgu süresi Parquet {kodek}", sum(s) / len(s), "s", TEKRAR, f"tek tek: {s}"),
            ("Z4", f"Parquet {kodek} dosya sayısı / ort. boyut", f"{adet} / {round(boyut/max(adet,1)/2**20, 2)}",
             "adet / MiB", 1, ""),
        ])

    # Pushdown kanıtı (Z2): JSON ve Parquet planlarındaki PushedFilters / ReadSchema
    with open(os.path.join(KANIT, "explain-bicim.txt"), "w", encoding="utf-8") as f:
        f.write("=== JSON ===\n" + plan_metni(sorgu(json_df)) + "\n\n=== Parquet (snappy) ===\n"
                + plan_metni(sorgu(spark.read.parquet(f"{KOK}islenmis/bicim/snappy/"))))


# ── 4. Bölüm anahtarı ve sıcak nokta (Z3) ──────────────────────────────────
# Spark'ın hashpartitioning'i gibi: bölüm = pmod(murmur3(anahtar), 8). En dolu bölüm ÷ ortalama.
BOLUM = 8
# 1 GB sürücü belleğinde temiz.cache() OutOfMemoryError verdi (kanit/olcum_depolama.log) → yalnızca
# anahtar sütunları, diske.
t = temiz.select("kaynak", "kategori", "konu", "tarih", "haber_id").persist(StorageLevel.DISK_ONLY)
toplam = t.count()

def denge(ad, kol):
    k = t.select(kol.alias("k"))
    anahtar_say = k.groupBy("k").count()
    en_buyuk = anahtar_say.agg(F.max("count")).first()[0]
    farkli = anahtar_say.count()
    bolumler = k.groupBy(F.pmod(F.hash("k"), F.lit(BOLUM)).alias("b")).count()
    b = bolumler.agg(F.max("count"), F.count("*")).first()
    ort = toplam / BOLUM
    return (ad, farkli, round(100 * en_buyuk / toplam, 1), round(b[0] / ort, 2), b[1])

adaylar = [
    ("kaynak", F.col("kaynak")),
    ("kategori", F.col("kategori")),
    ("konu", F.col("konu")),
    ("tarih", F.col("tarih").cast("string")),
    ("kaynak+kategori", F.concat_ws("|", "kaynak", "kategori")),
    ("haber_id", F.col("haber_id")),
    ("kaynak+tuz(8)", F.concat_ws("|", "kaynak", F.pmod(F.hash("haber_id"), F.lit(8)).cast("string"))),
]
sonuc = [denge(ad, kol) for ad, kol in adaylar]
satirlar = []
for ad, farkli, pay, oran, dolu in sonuc:
    satirlar.append(("Z3", f"anahtar {ad}: farklı değer / en büyük anahtarın payı",
                     f"{farkli} / %{pay}", "adet / %", 1, ""))
    satirlar.append(("Z3", f"anahtar {ad}: en dolu bölüm ÷ ortalama ({BOLUM} bölüm)", oran, "kat", 1,
                     f"boş olmayan bölüm: {dolu}/{BOLUM}"))
olcum_yaz(satirlar)
csv_yaz(spark.createDataFrame(sonuc, ["anahtar", "farkli_deger", "en_buyuk_pay_yuzde",
                                       "en_dolu_bolum_bolu_ortalama", "dolu_bolum"]), "z3_anahtar_dengesi.csv")
csv_yaz(t.groupBy("kaynak").count(), "z3_kaynak_dagilimi.csv", sirala=[F.desc("count")])
spark.stop()
