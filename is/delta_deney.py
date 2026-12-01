# -*- coding: utf-8 -*-
"""TABLO BİÇİMİ DENEYLERİ (Z7, Z4) — Delta Lake.

  --adim ekle      yeni günü (s3://ham/haber_yeni) temizleyip tablolar/haber'e EKLER → yeni sürüm;
                   DESCRIBE HISTORY + versionAsOf ile eski sürümü okur
  --adim hazirla   atomiklik deneyi için iki hedefi aynı veriyle doldurur: Delta ve çıplak Parquet
  --adim yaz --hedef delta|parquet
                   hedefin üzerine BÜYÜK bir yazma başlatır; adim2.ps1 bu işi yazarken öldürür (kill -9)
  --adim kontrol   öldürmeden sonra iki hedefi okur: hangisi sağlam kaldı?
"""
import argparse, os, time
from pyspark.sql import SparkSession, functions as F
import haber_ortak as o

ap = argparse.ArgumentParser()
ap.add_argument("--adim", required=True, choices=["ekle", "hazirla", "yaz", "kontrol"])
ap.add_argument("--hedef", choices=["delta", "parquet"])
a = ap.parse_args()

spark = SparkSession.builder.appName(f"delta-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
DELTA_HEDEF = f"{o.KOK}tablolar/haber_atomik"
PARQUET_HEDEF = f"{o.KOK}islenmis/haber_atomik/"
ISARET = os.path.join(o.KANIT, ".yazma_basladi")


def gecmis(yol):
    return spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").select(
        "version", "timestamp", "operation", "operationParameters", "operationMetrics")


if a.adim == "ekle":
    once = spark.read.format("delta").load(o.TABLO)
    v_once = gecmis(o.TABLO).agg(F.max("version")).first()[0]
    n_once = once.count()
    yeni_ham = spark.read.schema(o.SEMA).json(f"{o.KOK}ham/haber_yeni/")
    yeni, kar = o.temizle(yeni_ham)
    # replaceWhere: o günün bölümünü atomik olarak DEĞİŞTİRİR → komut iki kez çalışsa da gün iki kez eklenmez
    # (ilk denemede append kullanmıştık; betik hata verip yeniden çalışınca veri ikiye katlanacaktı — H3 idempotentlik)
    gunler = [r[0] for r in yeni.select(F.date_format("tarih", "yyyy-MM-dd")).distinct().collect()]
    kosul = " OR ".join(f"tarih = '{g}'" for g in gunler)
    yeni.write.format("delta").mode("overwrite").option("replaceWhere", kosul).save(o.TABLO)
    v_sonra = gecmis(o.TABLO).agg(F.max("version")).first()[0]
    n_sonra = spark.read.format("delta").load(o.TABLO).count()
    n_eski = spark.read.format("delta").option("versionAsOf", v_once).load(o.TABLO).count()
    tarihler = [r[0] for r in spark.read.format("delta").load(o.TABLO)
                .select(F.date_format("tarih", "yyyy-MM-dd").alias("t")).distinct().orderBy("t").collect()]
    with open(os.path.join(o.KANIT, "delta-gecmis.txt"), "w", encoding="utf-8") as f:
        f.write("DESCRIBE HISTORY delta.`s3a://tablolar/haber`\n")
        for r in gecmis(o.TABLO).orderBy("version").collect():
            f.write(f"  v{r['version']}  {r['timestamp']}  {r['operation']:<8} "
                    f"{dict(r['operationParameters'])}  {dict(r['operationMetrics'] or {})}\n")
        f.write(f"\nsürüm {v_once} (eklemeden önce) satır: {n_once:,}\n")
        f.write(f"sürüm {v_sonra} (ekledikten sonra) satır: {n_sonra:,}\n")
        f.write(f"zaman yolculuğu: versionAsOf={v_once} ile okunan satır: {n_eski:,}\n")
        f.write(f"tablodaki tarihler: {tarihler[0]} … {tarihler[-1]} ({len(tarihler)} gün)\n")
    print(open(os.path.join(o.KANIT, "delta-gecmis.txt"), encoding="utf-8").read())
    o.olcum_yaz([
        ("Z7", "Delta sürüm (eklemeden önce → sonra)", f"{v_once} → {v_sonra}", "sürüm", 1, "replaceWhere ile o günün bölümü = tek commit"),
        ("Z7", "satır (önce → sonra)", f"{n_once} → {n_sonra}", "satır", 1, "yeni gün: 2026-12-01"),
        ("Z7", "versionAsOf ile eski sürüm satırı", n_eski, "satır", 1, f"versionAsOf={v_once}"),
    ])

elif a.adim == "hazirla":
    kaynak = spark.read.format("delta").load(o.TABLO)
    kaynak.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(DELTA_HEDEF)
    kaynak.write.mode("overwrite").parquet(PARQUET_HEDEF)
    n = spark.read.format("delta").load(DELTA_HEDEF).count()
    m = spark.read.parquet(PARQUET_HEDEF).count()
    o.olcum_yaz([("Z7", "atomiklik deneyi başlangıç satırı (Delta / Parquet)", f"{n} / {m}", "satır", 1, "")])

elif a.adim == "yaz":
    # Bilerek yavaş ve büyük bir yazma: 64 parçaya dağıt, metni çoğalt → yazma 20+ s sürsün.
    veri = (spark.read.format("delta").load(o.TABLO)
            .withColumn("metin", F.concat_ws(" ", F.col("metin"), F.col("metin"), F.col("metin")))
            .repartition(64))
    open(ISARET, "w").write(a.hedef)
    print(f"YAZMA BAŞLADI → {a.hedef}", flush=True)
    t0 = time.perf_counter()
    if a.hedef == "delta":
        veri.write.format("delta").mode("overwrite").save(DELTA_HEDEF)
    else:
        veri.write.mode("overwrite").parquet(PARQUET_HEDEF)
    print(f"YAZMA BİTTİ ({time.perf_counter()-t0:.1f} s) — öldürme geç kaldı!", flush=True)

elif a.adim == "kontrol":
    satirlar, rapor = [], []
    # Delta
    try:
        n = spark.read.format("delta").load(DELTA_HEDEF).count()
        g = gecmis(DELTA_HEDEF).orderBy("version").collect()
        rapor.append(f"Delta: okunabildi, {n:,} satır; sürümler: " +
                     ", ".join(f"v{r['version']} {r['operation']}" for r in g))
        satirlar.append(("Z7", "öldürmeden sonra Delta satırı", n, "satır", 1,
                         f"son sürüm v{g[-1]['version']} ({g[-1]['operation']})"))
    except Exception as e:
        rapor.append(f"Delta: OKUNAMADI — {type(e).__name__}: {str(e)[:300]}")
        satirlar.append(("Z7", "öldürmeden sonra Delta", "okunamadı", "", 1, str(e)[:120]))
    # Çıplak Parquet
    adet, boyut = o.dizin_ozeti(spark, PARQUET_HEDEF)
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(PARQUET_HEDEF + "_SUCCESS")
    basari = p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)
    try:
        m = spark.read.parquet(PARQUET_HEDEF).count()
        rapor.append(f"Parquet: okunabildi, {m:,} satır; _SUCCESS var mı: {basari}; dosya: {adet}")
        satirlar.append(("Z7", "öldürmeden sonra çıplak Parquet satırı", m, "satır", 1,
                         f"_SUCCESS={basari}, {adet} dosya"))
    except Exception as e:
        rapor.append(f"Parquet: OKUNAMADI — {type(e).__name__}: {str(e)[:300]}; _SUCCESS: {basari}; dosya: {adet}")
        satirlar.append(("Z7", "öldürmeden sonra çıplak Parquet", "okunamadı", "", 1,
                         f"_SUCCESS={basari}, {adet} dosya; {type(e).__name__}"))
    with open(os.path.join(o.KANIT, "atomik-deney.txt"), "a", encoding="utf-8") as f:
        f.write(time.strftime("%Y-%m-%d %H:%M:%S") + "\n" + "\n".join(rapor) + "\n\n")
    print("\n".join(rapor))
    o.olcum_yaz(satirlar)

spark.stop()
