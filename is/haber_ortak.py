# -*- coding: utf-8 -*-
"""Şablon 4 (haber) için toplu işlerin ortak parçaları: yollar, şema, temizleme, konu çıkarımı.

Bütün yollar BSM_KOK ortam değişkenine göre kurulur (varsayılan: kitin S3'ü, s3a://).
Yerel deneme için:  BSM_KOK=file:///tmp/yerel/  spark-submit is/toplu_is.py
"""
import csv, os, time
from pyspark.sql import functions as F, types as T

KOK = os.environ.get("BSM_KOK", "s3a://")
HAM = f"{KOK}ham/haber/"
BOYUT = f"{KOK}ham/boyut/haber/kaynaklar.csv"
TABLO = f"{KOK}tablolar/haber"                 # temiz olaylar (Delta)
KARANTINA = f"{KOK}tablolar/haber_karantina"   # zorunlu alanı eksik kayıtlar (Delta)
SONUC = f"{KOK}tablolar/haber_sonuc"           # toplu soruların sonuçları (Delta, alt klasörler)
KANIT = os.environ.get("BSM_KANIT", "/kit/kanit")

# H2: şemayı elle veriyoruz — çıkarım (inferSchema) bütün JSON'u bir kez fazladan okur.
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("haber_id", T.StringType()),
    T.StructField("kaynak", T.StringType()),
    T.StructField("kategori", T.StringType()),
    T.StructField("baslik", T.StringType()),
    T.StructField("metin", T.StringType()),
])
ALANLAR = [f.name for f in SEMA.fields]
ZORUNLU = ["olay_zamani", "haber_id", "kaynak", "kategori", "baslik"]   # soruların ihtiyaç duyduğu alanlar

# Üreticinin konu listesi (araclar/uretici.py KONULAR) — başlığın ilk sözcüğü bunlardan biridir.
KONULAR = ["enflasyon", "faiz", "deprem", "seçim", "yapay zekâ", "transfer", "aşı", "sınav", "ihracat",
           "turizm", "konser", "iklim", "borsa", "maç", "üniversite", "hastane"]


def tr_kucuk(kol):
    """Türkçe küçük harf: Java'nın lower()'ı 'İ'yi 'i̇' (noktalı) yapar, 'I'yı 'i' yapar — ikisi de yanlış."""
    return F.lower(F.translate(kol, "İI", "iı"))


def konu_kolonu(baslik_kol):
    """Başlık 'Enflasyon açıklandı' ya da 'Enflasyondaki gelişmeler …' biçiminde: konu = başlığın öneki."""
    b = tr_kucuk(baslik_kol)
    ifade = None
    for k in KONULAR:
        kosul = b.startswith(k)
        ifade = F.when(kosul, F.lit(k)) if ifade is None else ifade.when(kosul, F.lit(k))
    return ifade.otherwise(F.lit(None))


def ham_oku(spark):
    """Ham JSON satırları (şemalı) + tarih bölüm sütunu (dizin adından)."""
    return spark.read.schema(SEMA).json(HAM)


def zenginlestir(df):
    return (df.withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .withColumn("tarih", F.to_date("olay_zamani"))
              .withColumn("tarih_tr", F.to_date(F.col("olay_zamani") + F.expr("INTERVAL 3 HOURS")))
              .withColumn("saat_tr", F.hour(F.col("olay_zamani") + F.expr("INTERVAL 3 HOURS")))
              .withColumn("konu", konu_kolonu(F.col("baslik"))))


def temizle(ham):
    """Z10 kararı: (1) birebir aynı satırlar tekrar → atılır; (2) zorunlu alanı boş satır → karantina.
    metin boşsa kayıt tutulur (toplu sorular metni kullanmaz). Dönüş: (temiz, karantina)."""
    tekrarsiz = ham.dropDuplicates(ALANLAR)
    eksik = None
    for a in ZORUNLU:
        k = F.col(a).isNull()
        eksik = k if eksik is None else (eksik | k)
    karantina = tekrarsiz.filter(eksik)
    temiz = tekrarsiz.filter(~eksik)
    return zenginlestir(temiz), karantina


def boyut_oku(spark):
    return spark.read.option("header", True).csv(BOYUT) \
                .withColumn("kurulus_yili", F.col("kurulus_yili").cast("int"))


def sure(f, tekrar=1):
    """f'yi tekrar kez çalıştırır, süreleri (s) liste olarak döndürür."""
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        f()
        sureler.append(round(time.perf_counter() - t0, 3))
    return sureler


def olcum_yaz(satirlar):
    """kanit/olcumler.csv'ye ekler: bilesen, olcum, deger, birim, tekrar, not."""
    yol = os.path.join(KANIT, "olcumler.csv")
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "bilesen", "olcum", "deger", "birim", "tekrar", "not"])
        an = time.strftime("%Y-%m-%dT%H:%M:%S")
        for s in satirlar:
            w.writerow([an, *s])
    for s in satirlar:
        print("  OLCUM", " | ".join(str(x) for x in s))


def csv_yaz(df, ad, sirala=None):
    """Küçük bir sonucu kanit/ altına CSV olarak yazar (grafikler için)."""
    if sirala:
        df = df.orderBy(*sirala)
    satirlar = df.collect()
    yol = os.path.join(KANIT, ad)
    with open(yol, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow(list(r))
    print(f"  -> {yol} ({len(satirlar)} satır)")


def plan_metni(df, mod="formatted"):
    return df._sc._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), mod)


def dizin_ozeti(spark, yol):
    """Hadoop FileSystem ile bir dizindeki veri dosyalarının sayısı ve toplam boyutu (bayt)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    adet = toplam = 0
    while it.hasNext():
        d = it.next()
        ad = d.getPath().getName()
        if ad.startswith("_") or ad.startswith(".") or "_delta_log" in d.getPath().toString():
            continue
        adet += 1
        toplam += d.getLen()
    return adet, toplam
