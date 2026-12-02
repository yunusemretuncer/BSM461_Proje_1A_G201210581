# -*- coding: utf-8 -*-
"""AKIŞ DENEYİ MUTABAKATI (Z8) — bir deneyin sonunda: gönderilen = sayılan mı?

  docker compose exec spark spark-submit is/akis_ozet.py --deney a --uretici-log kanit/akis-uretici-a.log

Kaynaklar: üreticinin günlüğü (gönderdiği olay sayısı, tekrarlar hariç) · tablolar/akis_ham/<deney> (Kafka'dan
okunan HER mesaj, Delta) · MongoDB sonuç koleksiyonları · kanit/akis-ilerleme-<deney>.jsonl (Spark ilerleme).
"""
import argparse, json, os, re
from pyspark.sql import SparkSession, functions as F
from pymongo import MongoClient
import haber_ortak as o

ap = argparse.ArgumentParser()
ap.add_argument("--deney", required=True)
ap.add_argument("--uretici-log", required=True, nargs="+", help="bir ya da birden çok üretici günlüğü")
ap.add_argument("--not", dest="aciklama", default="")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"akis-ozet-{a.deney}").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

gonderilen = 0
for yol in a.uretici_log:
    m = re.findall(r"toplam ([\d.]+) olay", open(os.path.join("/kit", yol), encoding="utf-8").read())
    gonderilen += int(m[-1].replace(".", "")) if m else 0

ham = spark.read.format("delta").load(f"{o.KOK}tablolar/akis_ham/{a.deney}")
kafka_mesaj = ham.count()
tekil_mesaj = ham.select("kafka_bolum", "kafka_ofset").distinct().count()   # Spark aynı ofseti 2 kez yazdı mı?
kirli = ham.filter("kirli").count()
temiz = ham.filter("NOT kirli")
temiz_tekil = temiz.select("haber_id").distinct().count()
tekrar = temiz.count() - temiz_tekil
bolumler = {r["kafka_bolum"]: r["count"] for r in ham.groupBy("kafka_bolum").count().collect()}
bolum_kaynak = (ham.groupBy("kafka_bolum").agg(F.array_sort(F.collect_set("kaynak")).alias("k")).collect())

db = MongoClient("mongodb://mongo:27017")["haber_servis"]
def toplam(kol):
    r = list(db[f"{a.deney}_{kol}"].aggregate([{"$group": {"_id": None, "t": {"$sum": "$haber"}}}]))
    return r[0]["t"] if r else 0
sayilan_150, sayilan_30 = toplam("kategori_hizi"), toplam("deney_wm30")
uyarilar = list(db[f"{a.deney}_uyarilar"].find({}, {"gecikme_ms": 1, "konu": 1}))
gecikme = sorted(u["gecikme_ms"] for u in uyarilar)
def yuzdelik(x, p):
    return x[min(len(x) - 1, int(round(p / 100 * (len(x) - 1))))] if x else None

ilerleme = [json.loads(s) for s in open(os.path.join(o.KANIT, f"akis-ilerleme-{a.deney}.jsonl"), encoding="utf-8")]
def sorgu_ozet(ad):
    p = [x for x in ilerleme if x["sorgu"] == ad]
    sureler = sorted(x["sure_ms"] for x in p if x["girdi"] > 0)
    detay = {}
    for x in p:
        if x["girdi"] > 0:
            for k, v in (x.get("sure_detay") or {}).items():
                detay.setdefault(k, []).append(v)
    hizlar = [x for x in p if x["girdi"] > 0 and x.get("islem_hizi")]
    return {"yigin": len(p), "atilan": sum(x["watermark_atilan"] for x in p),
            "detay_p50": {k: yuzdelik(sorted(v), 50) for k, v in detay.items()},
            "girdi_hizi_ort": round(sum(x["girdi_hizi"] or 0 for x in hizlar) / max(len(hizlar), 1), 1),
            "islem_hizi_ort": round(sum(x["islem_hizi"] for x in hizlar) / max(len(hizlar), 1), 1),
            "sure_p50": yuzdelik(sureler, 50), "sure_p95": yuzdelik(sureler, 95),
            "durum_bellek_max": max((x["durum_bellek"] for x in p), default=0)}
q = {ad: sorgu_ozet(ad) for ad in ["ham", "a1", "a2", "w30"]}

satir_bolum = ", ".join(f"b{b}={n} ({'+'.join(k for k in next(r['k'] for r in bolum_kaynak if r['kafka_bolum']==b) if k)})"
                        for b, n in sorted(bolumler.items()))
ozet = f"""AKIŞ DENEYİ '{a.deney}' — {a.aciklama}
  üreticinin gönderdiği olay (tekrarlar hariç)   : {gonderilen:,}
  Kafka'dan okunan mesaj (Delta ham tablosu)     : {kafka_mesaj:,}   (tekil bölüm+ofset: {tekil_mesaj:,})
    ↳ kirli (zorunlu alanı boş, sayıma alınmaz)   : {kirli:,}
    ↳ tekrar eden haber_id (üretici 2 kez yolladı): {tekrar:,}
    ↳ temiz ve tekil haber                        : {temiz_tekil:,}
  A2 sayımı, watermark 150 sn (MongoDB toplamı)  : {sayilan_150:,}   eksik: {temiz_tekil - sayilan_150:,}
     Spark'ın 'watermark yüzünden atıldı' sayısı : {q['a2']['atilan']:,}
  W30 sayımı, watermark 30 sn                    : {sayilan_30:,}   eksik: {temiz_tekil - sayilan_30:,}
     Spark'ın 'watermark yüzünden atıldı' sayısı : {q['w30']['atilan']:,}
  Kafka bölümlerine dağılım (anahtar = kaynak)   : {satir_bolum}
  A1 gündem alarmı: {len(uyarilar)} alarm; uyarı gecikmesi (son olayın Kafka'ya varışı → MongoDB'ye alarm)
     p50={yuzdelik(gecikme,50)} ms  p95={yuzdelik(gecikme,95)} ms  en fazla={gecikme[-1] if gecikme else None} ms
  yığın süresi (ms, girdi olan yığınlar) p50/p95 : a1 {q['a1']['sure_p50']}/{q['a1']['sure_p95']} · a2 {q['a2']['sure_p50']}/{q['a2']['sure_p95']} · w30 {q['w30']['sure_p50']}/{q['w30']['sure_p95']}
  a1 yığın süresinin parçaları (p50, ms)        : {q['a1']['detay_p50']}
  a1 ortalama girdi hızı / işleme hızı (olay/s)  : {q['a1']['girdi_hizi_ort']} / {q['a1']['islem_hizi_ort']}
  EN KÖTÜ uyarı gecikmesi ≈ önceki yığının süresi + bu yığının süresi; a1 yığın p95 = {q['a1']['sure_p95']} ms
  en büyük durum belleği (bayt)                  : a1 {q['a1']['durum_bellek_max']:,} · a2 {q['a2']['durum_bellek_max']:,} · w30 {q['w30']['durum_bellek_max']:,}
"""
print(ozet)
with open(os.path.join(o.KANIT, f"akis-ozet-{a.deney}.txt"), "w", encoding="utf-8") as f:
    f.write(ozet)
D = f"deney {a.deney}"
o.olcum_yaz([
    ("Z8", f"{D}: gönderilen olay", gonderilen, "olay", 1, a.aciklama),
    ("Z8", f"{D}: Kafka mesajı / kirli / tekrar / temiz-tekil", f"{kafka_mesaj} / {kirli} / {tekrar} / {temiz_tekil}", "mesaj", 1, ""),
    ("Z8", f"{D}: sayıma girmeyen, watermark 150 sn", temiz_tekil - sayilan_150, "olay", 1, f"Spark watermark_atilan={q['a2']['atilan']}"),
    ("Z8", f"{D}: sayıma girmeyen, watermark 30 sn", temiz_tekil - sayilan_30, "olay", 1, f"Spark watermark_atilan={q['w30']['atilan']}"),
    ("Z8", f"{D}: uyarı gecikmesi p50 / p95 / max", f"{yuzdelik(gecikme,50)} / {yuzdelik(gecikme,95)} / {gecikme[-1] if gecikme else None}", "ms", len(gecikme), "son olay Kafka'da → alarm MongoDB'de"),
    ("Z8", f"{D}: a1 yığın süresi p50 / p95", f"{q['a1']['sure_p50']} / {q['a1']['sure_p95']}", "ms", q['a1']['yigin'], "tetik 2 sn; yığın bu süreden uzunsa olaylar sırada bekler"),
    ("Z8", f"{D}: a1 yığın süresi parçaları p50", json.dumps(q['a1']['detay_p50']), "ms", q['a1']['yigin'], "walCommit/commitOffsets = checkpoint yazımı"),
    ("Z8", f"{D}: Kafka bölüm dağılımı", json.dumps(dict(sorted(bolumler.items()))), "mesaj", 1, "anahtar=kaynak"),
])
spark.stop()
