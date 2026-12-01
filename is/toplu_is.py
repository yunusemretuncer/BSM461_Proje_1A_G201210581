# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 4 (haber). Kitin iskeletinden türetildi (orijinali: git geçmişinde).

  docker compose exec spark spark-submit is/toplu_is.py [--ui-bekle 120] [--perf]

ham JSON (s3://ham/haber) → temizle (tekrar at, eksik zorunlu alan → karantina) → konu çıkar
→ kaynaklar.csv ile join → Delta tablosu (s3://tablolar/haber) → iki toplu soru → sonuç tabloları + CSV.

Toplu sorular:
  T1  Kaynak karşılaştırması: hangi kaynak ne kadar haber üretiyor, hangi kategoriye yoğunlaşıyor,
      kaynak türüne (ajans / gazete / portal) göre fark var mı?
  T2  Gündemin seyri: saat saat en çok geçen konu ne, gündem ne kadar sürede değişiyor?
      Günün saatine göre haber yoğunluğu nasıl?
Bağlantılı haftalar: H2, H4, H6–H7 (explain, join stratejisi, shuffle), H9 (Delta)
"""
import argparse, os, time
from pyspark.sql import SparkSession, functions as F, Window as W
from haber_ortak import (TABLO, KARANTINA, SONUC, KANIT, ham_oku, temizle, boyut_oku, sure, olcum_yaz,
                         csv_yaz, plan_metni)

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", default="haber", choices=["haber"])
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI'ı kaç saniye açık tut")
ap.add_argument("--perf", action="store_true", help="performans deneyini (join stratejisi, shuffle bölümü) çalıştır")
a = ap.parse_args()

spark = SparkSession.builder.appName("toplu-haber").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t_bas = time.perf_counter()

# ── 1. Oku, temizle, zenginleştir ──────────────────────────────────────────
ham = ham_oku(spark)
temiz, karantina = temizle(ham)

# ── 2. Delta'ya yaz (atomik: ya tamamı ya hiçbiri — H9) ────────────────────
# tarih'e göre bölümlü: soruların çoğu bir tarih aralığına bakar → bölüm budama (PartitionFilters).
t0 = time.perf_counter()
temiz.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
     .partitionBy("tarih").save(TABLO)
karantina.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KARANTINA)
olcum_yaz([("Z5", "temizle + Delta'ya yaz süresi", round(time.perf_counter() - t0, 2), "s", 1,
            "3 M ham satır → tablolar/haber + karantina")])

olaylar = spark.read.format("delta").load(TABLO)
kaynaklar = boyut_oku(spark)

# ── 3. T1 — kaynak karşılaştırması (join + toplulaştırma) ─────────────────
def t1_sorgu(df):
    j = df.join(kaynaklar, "kaynak", "left")
    kaynak_kat = j.groupBy("kaynak", "tur", "sehir", "kategori").agg(F.count("*").alias("haber"))
    w = W.partitionBy("kaynak")
    return (kaynak_kat
            .withColumn("kaynak_toplam", F.sum("haber").over(w))
            .withColumn("kategori_payi", F.round(100 * F.col("haber") / F.col("kaynak_toplam"), 1))
            .withColumn("sira", F.row_number().over(w.orderBy(F.desc("haber")))))

t1 = t1_sorgu(olaylar)
with open(os.path.join(KANIT, "explain-1.txt"), "w", encoding="utf-8") as f:
    f.write("# T1 — kaynak karşılaştırması: olaylar ⋈ kaynaklar.csv → groupBy(kaynak, kategori) → pencere\n\n")
    f.write(plan_metni(t1))
t1.write.format("delta").mode("overwrite").save(f"{SONUC}/t1_kaynak_kategori")
t1_ozet = (spark.read.format("delta").load(f"{SONUC}/t1_kaynak_kategori")
           .filter("sira = 1")
           .select("kaynak", "tur", "sehir", F.col("kaynak_toplam").alias("haber"),
                   F.col("kategori").alias("en_sik_kategori"), "kategori_payi"))
genel = olaylar.count()
t1_ozet = t1_ozet.withColumn("kaynak_payi", F.round(100 * F.col("haber") / F.lit(genel), 1))
csv_yaz(t1_ozet, "t1_kaynak_ozet.csv", sirala=[F.desc("haber")])
csv_yaz(spark.read.format("delta").load(f"{SONUC}/t1_kaynak_kategori")
             .select("kaynak", "kategori", "haber", "kategori_payi"),
        "t1_kaynak_kategori.csv", sirala=["kaynak", F.desc("haber")])
csv_yaz(olaylar.join(kaynaklar, "kaynak").groupBy("tur").agg(F.count("*").alias("haber"),
        F.countDistinct("kaynak").alias("kaynak_sayisi")), "t1_tur.csv", sirala=[F.desc("haber")])

# ── 4. T2 — gündemin seyri (saat × konu) ve günün saatine göre yoğunluk ────
saat_konu = (olaylar.groupBy("tarih_tr", "saat_tr", "konu").agg(F.count("*").alias("haber"))
             .withColumn("saat_toplam", F.sum("haber").over(W.partitionBy("tarih_tr", "saat_tr")))
             .withColumn("pay", F.round(100 * F.col("haber") / F.col("saat_toplam"), 1)))
saat_konu.write.format("delta").mode("overwrite").save(f"{SONUC}/t2_saat_konu")
sk = spark.read.format("delta").load(f"{SONUC}/t2_saat_konu")
csv_yaz(sk, "t2_saat_konu.csv", sirala=["tarih_tr", "saat_tr", F.desc("haber")])
# Saat başına en çok geçen iki konu (gündem) — kaç saatte bir değişiyor?
w2 = W.partitionBy("tarih_tr", "saat_tr").orderBy(F.desc("haber"))
gundem = (sk.withColumn("r", F.row_number().over(w2)).filter("r <= 2")
            .groupBy("tarih_tr", "saat_tr").agg(F.array_sort(F.collect_list("konu")).alias("gundem"),
                                             F.round(F.sum("pay"), 1).alias("iki_konu_payi")))
csv_yaz(gundem.withColumn("gundem", F.concat_ws("+", "gundem")), "t2_gundem_saatlik.csv",
        sirala=["tarih_tr", "saat_tr"])
csv_yaz(olaylar.groupBy("saat_tr").agg(F.round(F.count("*") / F.countDistinct("tarih_tr"), 1).alias("gunluk_ort_haber")),
        "t2_saat_yogunluk.csv", sirala=["saat_tr"])

olcum_yaz([("Z5", "toplu iş toplam süresi (performans deneyi hariç)", round(time.perf_counter() - t_bas, 1),
            "s", 1, "oku+temizle+Delta+T1+T2+CSV")])

# ── 5. Performans kararı (Z5): join stratejisi ve shuffle bölüm sayısı ─────
if a.perf:
    TEKRAR = 3
    def calistir(df):
        df.write.format("noop").mode("overwrite").save()
    # okumayı ölçümden çıkar: yalnızca join + shuffle karşılaştırılsın. Tüm tabloyu cache() etmek 1 GB
    # sürücü belleğinde OutOfMemoryError verdi (kanit/toplu_is.log) → T1'in kullandığı iki sütun yeter.
    olaylar = olaylar.select("kaynak", "kategori").cache()
    olaylar.count()

    def deney(etiket, ayarlar):
        for k, v in ayarlar.items():
            spark.conf.set(k, v)
        sorgu = t1_sorgu(olaylar)
        s = sure(lambda: calistir(sorgu), TEKRAR)
        plan = plan_metni(sorgu)
        strateji = ("BroadcastHashJoin" if "BroadcastHashJoin" in plan else
                    "SortMergeJoin" if "SortMergeJoin" in plan else "?")
        with open(os.path.join(KANIT, f"explain-perf-{etiket}.txt"), "w", encoding="utf-8") as f:
            f.write(plan)
        olcum_yaz([("Z5", f"T1 süresi — {etiket}", round(sum(s) / len(s), 3), "s", TEKRAR,
                    f"join={strateji}; tek tek: {s}")])

    deney("broadcast_8bolum", {"spark.sql.autoBroadcastJoinThreshold": "10485760",
                               "spark.sql.shuffle.partitions": "8"})
    deney("sortmerge_8bolum", {"spark.sql.autoBroadcastJoinThreshold": "-1",
                               "spark.sql.shuffle.partitions": "8"})
    deney("broadcast_200bolum", {"spark.sql.autoBroadcastJoinThreshold": "10485760",
                                 "spark.sql.shuffle.partitions": "200"})
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")

if a.ui_bekle:
    print(f"Spark UI açık: http://localhost:4040 — {a.ui_bekle} s bekleniyor (Stages ve bir aşamanın "
          f"görev süresi dağılımının ekran görüntüsünü alın)", flush=True)
    time.sleep(a.ui_bekle)
spark.stop()
