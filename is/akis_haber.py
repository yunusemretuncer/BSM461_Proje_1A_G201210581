# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 4 (haber). Kitin akis_iskelet.py dosyasından türetildi.

  docker compose exec spark spark-submit is/akis_haber.py --deney a --konu haberler --sure 260

Kafka → JSON çöz → zorunlu alan filtresi → (watermark + haber_id tekrar ayıklama) → üç sorgu:
  A1  Gündem alarmı (eşik): kayan 5 dk pencerede (1 dk kaydırma) bir konunun haber sayısı eşiği aştı mı?
      Eşik senaryo kartından: konunun payı %15'i aşarsa "gündeme oturdu" → 0,15 × 120 haber/s × 300 s = 5400.
  A2  Kategori hızı (sıralama/eğilim): sabit 1 dk pencerede kategori başına haber sayısı.
  W30 Watermark deneyi: A2 ile aynı sayım, ama 30 sn watermark ile → kaç olay sayıma GİRMİYOR?
  HAM Ham olaylar Delta'ya (tablolar/akis_ham/<deney>) — mutabakat ve yeniden başlatma deneyi için.

Karar (senaryo kartı: uyarı ≤ 5 sn, %15 olay ≤ 2 dk geç, hiçbir olay kaybolmamalı):
  · watermark 150 sn  = en büyük gecikme (120 sn) + 30 sn pay → kartın verdiği gecikme sınırında kayıp yok.
  · outputMode update + 2 sn tetikleme → pencere kapanmayı BEKLEMEDEN her 2 sn'de güncel sayı yazılır;
    uyarı ilk eşik aşımında çıkar. Bedeli: 150 sn boyunca durum (state) bellekte tutulur ve bir pencerenin
    sayısı geç gelen olaylarla sonradan artabilir (azalamaz → verilmiş bir alarm geri alınmaz).
  · Teslim: Kafka ofsetleri checkpoint'te (en az bir kez) + MongoDB'ye (pencere, anahtar) _id'siyle
    upsert ve Delta'nın toplu-iş kimliği (txn) → tekrar işlenen yığın sonucu değiştirmez → sonuçta tam bir kez.
Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka) · H11 (pencere, watermark, garanti)
"""
import argparse, json, os, time
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F
from haber_ortak import SEMA, ZORUNLU, konu_kolonu, KOK, KANIT

ap = argparse.ArgumentParser()
ap.add_argument("--deney", required=True, help="deney adı (çıktı yolları ve Mongo koleksiyon öneki)")
ap.add_argument("--konu", default="haberler", help="Kafka konusu")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra kendiliğinden dursun (0 = durmaz)")
ap.add_argument("--watermark", default="150 seconds")
ap.add_argument("--esik", type=int, default=5400)
ap.add_argument("--tetik", default="2 seconds")
ap.add_argument("--ckpt", default="s3", choices=["s3", "yerel"],
                help="checkpoint yeri: s3 (kalıcı, nesne deposu) ya da yerel (kapsayıcının diski)")
a = ap.parse_args()

TEST = os.environ.get("BSM_TEST")          # yerel deneme: Kafka yerine dosya kaynağı, Mongo yerine dosya
CKPT = (f"{KOK}islenmis/_checkpoint/akis-{a.deney}" if a.ckpt == "s3"
        else f"file:///tmp/ckpt/akis-{a.deney}")
spark = SparkSession.builder.appName(f"akis-{a.deney}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.streaming.metricsEnabled", "true")
spark.conf.set("spark.sql.session.timeZone", "UTC")         # collect() saf UTC datetime döndürsün
if TEST:
    spark.conf.set("spark.sql.shuffle.partitions", "4")

# ── 1. Kaynak ──────────────────────────────────────────────────────────────
# startingOffsets=earliest: her deney yeni bir konu kullanır → baştan okunur. İş yeniden başlarsa
# bu ayar YOK SAYILIR, Spark checkpoint'teki ofsetten devam eder (H10).
if TEST:
    ham = (spark.readStream.schema("value STRING").text(TEST)
           .withColumn("timestamp", F.current_timestamp())
           .withColumn("partition", F.lit(0)).withColumn("offset", F.lit(0).cast("long")))
else:
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", a.konu)
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", 20000)
           .load()
           .withColumn("value", F.col("value").cast("string")))

olaylar = (ham.select(F.from_json("value", SEMA).alias("o"), F.col("timestamp").alias("kafka_zamani"),
                      F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_ofset"))
              .select("o.*", "kafka_zamani", "kafka_bolum", "kafka_ofset")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

# HAM: hiçbir şey atmadan Delta'ya (kirli ve tekrar eden satırlar dahil) — mutabakat bunun üzerinden.
eksik = None
for k in ZORUNLU:
    eksik = F.col(k).isNull() if eksik is None else (eksik | F.col(k).isNull())
ham_cikti = olaylar.withColumn("kirli", eksik)

temiz = olaylar.filter(~eksik).withColumn("konu", konu_kolonu(F.col("baslik")))


def ayikla(df, wm):
    # Aynı haber_id watermark süresi içinde ikinci kez gelirse atılır (üretici bilerek tekrar gönderir).
    return df.withWatermark("olay_zamani", wm).dropDuplicatesWithinWatermark(["haber_id"])


ana = ayikla(temiz, a.watermark)
a1 = (ana.groupBy(F.window("olay_zamani", "5 minutes", "1 minute").alias("p"), "konu")
         .agg(F.count("*").alias("haber"), F.max("kafka_zamani").alias("son_kafka")))
a2 = (ana.groupBy(F.window("olay_zamani", "1 minute").alias("p"), "kategori")
         .agg(F.count("*").alias("haber")))
w30 = (ayikla(temiz, "30 seconds").groupBy(F.window("olay_zamani", "1 minute").alias("p"), "kategori")
          .agg(F.count("*").alias("haber")))

# ── 2. Servis deposu: MongoDB, idempotent upsert ──────────────────────────
if TEST:
    class _Kol:
        def __init__(s, ad): s.ad = ad
        def bulk_write(s, ops, ordered=False):
            with open(os.path.join(KANIT, f"test_{s.ad}.jsonl"), "a") as f:
                for op in ops: f.write(json.dumps(op._doc, default=str) + "\n")
    class _Db:
        def __getitem__(s, ad): return _Kol(ad)
    db = _Db()
    from pymongo import UpdateOne
else:
    from pymongo import MongoClient, UpdateOne
    db = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=5000)["haber_servis"]
K = lambda ad: db[f"{a.deney}_{ad}"]


def _utc(d):
    # PySpark zaman damgalarını sistemin yerel saatinde, saat dilimi bilgisi OLMADAN döndürür → UTC'ye çevir
    return d.astimezone(timezone.utc) if isinstance(d, datetime) else d


def pencere_satirlari(df):
    return [{k: _utc(v) for k, v in r.asDict().items()}
            for r in df.withColumn("bas", F.col("p.start")).withColumn("bit", F.col("p.end")).drop("p").collect()]


def yaz_a1(df, yigin_id):
    simdi = datetime.now(timezone.utc)
    ops, uyari = [], []
    for r in pencere_satirlari(df):
        _id = f"{r['bas']:%Y-%m-%dT%H:%M}|{r['konu']}"
        ops.append(UpdateOne({"_id": _id}, {"$set": {"pencere_bas": r["bas"], "pencere_bit": r["bit"],
                    "konu": r["konu"], "haber": r["haber"], "esik_asildi": r["haber"] >= a.esik,
                    "guncelleme": simdi}}, upsert=True))
        if r["haber"] >= a.esik:
            son = r["son_kafka"]
            # $setOnInsert: alarm yalnızca İLK aşımda yazılır; yığın tekrar işlense de ikinci alarm oluşmaz
            uyari.append(UpdateOne({"_id": _id}, {"$setOnInsert": {"pencere_bas": r["bas"], "konu": r["konu"],
                         "haber_ilk_asimda": r["haber"], "uyari_zamani": simdi, "son_olay_kafka": son,
                         "gecikme_ms": int((simdi - son).total_seconds() * 1000), "yigin": yigin_id}},
                         upsert=True))
    if ops: K("gundem_5dk").bulk_write(ops, ordered=False)
    if uyari: K("uyarilar").bulk_write(uyari, ordered=False)


def yaz_pencere(ad):
    def yaz(df, yigin_id):
        simdi = datetime.now(timezone.utc)
        ops = [UpdateOne({"_id": f"{r['bas']:%Y-%m-%dT%H:%M}|{r['kategori']}"},
                         {"$set": {"dakika": r["bas"], "kategori": r["kategori"], "haber": r["haber"],
                                   "guncelleme": simdi}}, upsert=True) for r in pencere_satirlari(df)]
        if ops: K(ad).bulk_write(ops, ordered=False)
    return yaz


# ── 3. Sorguları başlat ────────────────────────────────────────────────────
bicim = "parquet" if TEST else "delta"
sorgular = {
    "ham": ham_cikti.writeStream.format(bicim).outputMode("append")
           .option("checkpointLocation", f"{CKPT}/ham").trigger(processingTime="5 seconds")
           .start(f"{KOK}tablolar/akis_ham/{a.deney}"),
    "a1": a1.writeStream.outputMode("update").foreachBatch(yaz_a1)
           .option("checkpointLocation", f"{CKPT}/a1").trigger(processingTime=a.tetik).start(),
    "a2": a2.writeStream.outputMode("update").foreachBatch(yaz_pencere("kategori_hizi"))
           .option("checkpointLocation", f"{CKPT}/a2").trigger(processingTime=a.tetik).start(),
    "w30": w30.writeStream.outputMode("update").foreachBatch(yaz_pencere("deney_wm30"))
           .option("checkpointLocation", f"{CKPT}/w30").trigger(processingTime=a.tetik).start(),
}
open(os.path.join(KANIT, ".akis_hazir"), "w").write(a.deney)
print(f"AKIŞ BAŞLADI deney={a.deney} konu={a.konu} watermark={a.watermark} eşik={a.esik} checkpoint={CKPT}", flush=True)

# ── 4. İlerleme kaydı: her sorgunun yığın süreleri ve watermark'ın attığı satırlar ──
ilerleme = open(os.path.join(KANIT, f"akis-ilerleme-{a.deney}.jsonl"), "a", encoding="utf-8")
gorulen = {ad: set() for ad in sorgular}
bas = time.time()
try:
    while any(s.isActive for s in sorgular.values()):
        time.sleep(3)
        for ad, s in sorgular.items():
            for p in s.recentProgress:
                if p["batchId"] in gorulen[ad]:
                    continue
                gorulen[ad].add(p["batchId"])
                durum = p.get("stateOperators") or []
                ilerleme.write(json.dumps({
                    "sorgu": ad, "yigin": p["batchId"], "zaman": p["timestamp"],
                    "girdi": p["numInputRows"], "sure_ms": p["durationMs"].get("triggerExecution"),
                    "sure_detay": {k: v for k, v in p["durationMs"].items() if k != "triggerExecution"},
                    "girdi_hizi": p.get("inputRowsPerSecond"), "islem_hizi": p.get("processedRowsPerSecond"),
                    "watermark": p.get("eventTime", {}).get("watermark"),
                    "watermark_atilan": sum(o.get("numRowsDroppedByWatermark", 0) for o in durum),
                    "durum_satir": sum(o.get("numRowsTotal", 0) for o in durum),
                    "durum_bellek": sum(o.get("memoryUsedBytes", 0) for o in durum)}) + "\n")
        ilerleme.flush()
        for ad, s in sorgular.items():
            if s.exception():
                print(f"SORGU HATASI {ad}: {s.exception()}", flush=True)
        if a.sure and time.time() - bas > a.sure:
            print(f"{a.sure} sn doldu, sorgular durduruluyor", flush=True)
            for s in sorgular.values():
                s.stop()
finally:
    ilerleme.close()
spark.stop()
open(os.path.join(KANIT, f".akis_bitti-{a.deney}"), "w").write("bitti")
