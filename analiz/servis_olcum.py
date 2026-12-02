# -*- coding: utf-8 -*-
"""SERVİS DEPOSU ÖLÇÜMÜ (Z6) — MongoDB'deki akış sonuçları, kartın sınırı: servis sorgusu p99 ≤ 50 ms.

  docker compose exec araclar python analiz/servis_olcum.py --deney a

Erişim desenleri (pano / uygulama bu sorguları sorar):
  S1  "Şu an gündemde ne var?"  son 5 dk penceresinde eşiği aşan konular       — her 2 sn (pano yenilemesi)
  S2  "Bir konunun son 1 saati"   tek konunun pencereleri, zamana göre sıralı    — kullanıcı tıklayınca
  S3  "Kategori hızı, son 30 dk"  dakikalık kategori sayıları                    — her 10 sn
Her sorgu önce İNDEKSSİZ, sonra indeksle 500'er kez çalıştırılır; p50/p95/p99 ölçülür.
"""
import argparse, os, sys, time
from datetime import timedelta
from pymongo import MongoClient, ASCENDING, DESCENDING
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_olcum import olcum_yaz, KANIT

ap = argparse.ArgumentParser()
ap.add_argument("--deney", required=True)
ap.add_argument("--tekrar", type=int, default=500)
a = ap.parse_args()
db = MongoClient("mongodb://mongo:27017")["haber_servis"]
gundem, kat = db[f"{a.deney}_gundem_5dk"], db[f"{a.deney}_kategori_hizi"]

son = gundem.find_one(sort=[("pencere_bas", DESCENDING)])["pencere_bas"]
son_kat = kat.find_one(sort=[("dakika", DESCENDING)])["dakika"]
bir_konu = gundem.find_one({"esik_asildi": True}) or gundem.find_one()
SORGULAR = {
    "S1 gündem şimdi": lambda: list(gundem.find({"pencere_bas": son, "esik_asildi": True}, {"konu": 1, "haber": 1})),
    "S2 konu son 1 saat": lambda: list(gundem.find({"konu": bir_konu["konu"],
                                                    "pencere_bas": {"$gte": son - timedelta(hours=1)}})
                                         .sort("pencere_bas", ASCENDING)),
    "S3 kategori hızı 30 dk": lambda: list(kat.find({"dakika": {"$gte": son_kat - timedelta(minutes=30)}})
                                             .sort([("dakika", ASCENDING), ("haber", DESCENDING)])),
}


def olc(etiket):
    sonuc = {}
    for ad, f in SORGULAR.items():
        f()                                                       # ısınma
        s = []
        for _ in range(a.tekrar):
            t0 = time.perf_counter(); f(); s.append((time.perf_counter() - t0) * 1000)
        s.sort()
        p = lambda q: round(s[min(len(s) - 1, int(q / 100 * len(s)))], 2)
        sonuc[ad] = (p(50), p(95), p(99), len(f()))
        print(f"  {etiket:<9} {ad:<24} p50={p(50):>6} ms  p95={p(95):>6} ms  p99={p(99):>6} ms  ({sonuc[ad][3]} belge)")
    return sonuc


belge = {"gundem_5dk": gundem.count_documents({}), "kategori_hizi": kat.count_documents({})}
print(f"belge sayısı: {belge}")
for k in (gundem, kat):
    k.drop_indexes()
once = olc("indekssiz")
gundem.create_index([("pencere_bas", DESCENDING), ("esik_asildi", ASCENDING)])
gundem.create_index([("konu", ASCENDING), ("pencere_bas", ASCENDING)])
kat.create_index([("dakika", ASCENDING)])
sonra = olc("indeksli")
plan = gundem.find({"pencere_bas": son, "esik_asildi": True}).explain()["queryPlanner"]["winningPlan"]

olcum_yaz([("Z6", f"{ad} p50/p95/p99 ({et})", f"{s[0]} / {s[1]} / {s[2]}", "ms", a.tekrar,
            f"deney {a.deney}; {s[3]} belge döner; koleksiyon {belge}")
           for et, r in [("indekssiz", once), ("indeksli", sonra)] for ad, s in r.items()])
with open(os.path.join(KANIT, "servis-plan.txt"), "w", encoding="utf-8") as f:
    f.write(f"S1 kazanan plan (indeksli):\n{plan}\n")
