# -*- coding: utf-8 -*-
"""Z6 ölçek testi için SENTETİK servis verisi: deney a'nın gerçek MongoDB belgelerinden örnekleyerek,
kartın saklama süresi kadar (30 gün) pencere belgesi üretir. Sonuçlar raporda 'sentetik' diye etiketlenir.

  docker compose exec araclar python analiz/servis_olcek_hazirla.py --kaynak a --gun 30
  → koleksiyonlar: olcek30_gundem_5dk (30×1440 dk × 16 konu), olcek30_kategori_hizi (30×1440 × 8 kategori)
"""
import argparse, random, time
from datetime import timedelta
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--kaynak", default="a"); ap.add_argument("--gun", type=int, default=30)
a = ap.parse_args()
db = MongoClient("mongodb://mongo:27017")["haber_servis"]
r = random.Random(461)
g_ornek = [d["haber"] for d in db[f"{a.kaynak}_gundem_5dk"].find({}, {"haber": 1})]
k_ornek = [d["haber"] for d in db[f"{a.kaynak}_kategori_hizi"].find({}, {"haber": 1})]
konular = sorted(db[f"{a.kaynak}_gundem_5dk"].distinct("konu"))
kategoriler = sorted(db[f"{a.kaynak}_kategori_hizi"].distinct("kategori"))
son = db[f"{a.kaynak}_gundem_5dk"].find_one(sort=[("pencere_bas", -1)])["pencere_bas"]
ESIK = 5400
for ad in ("gundem_5dk", "kategori_hizi"):
    db.drop_collection(f"olcek{a.gun}_{ad}")
t0 = time.time()
gk, kk, gb, kb = db[f"olcek{a.gun}_gundem_5dk"], db[f"olcek{a.gun}_kategori_hizi"], [], []
for dk in range(a.gun * 1440):
    bas = son - timedelta(minutes=dk)
    for k in konular:
        h = r.choice(g_ornek)
        gb.append({"_id": f"{bas:%Y-%m-%dT%H:%M}|{k}", "pencere_bas": bas, "pencere_bit": bas + timedelta(minutes=5),
                   "konu": k, "haber": h, "esik_asildi": h >= ESIK})
    for k in kategoriler:
        kb.append({"_id": f"{bas:%Y-%m-%dT%H:%M}|{k}", "dakika": bas, "kategori": k, "haber": r.choice(k_ornek)})
    if len(gb) >= 20000:
        gk.insert_many(gb, ordered=False); kk.insert_many(kb, ordered=False); gb, kb = [], []
if gb: gk.insert_many(gb, ordered=False)
if kb: kk.insert_many(kb, ordered=False)
print(f"olcek{a.gun}: gundem_5dk {gk.count_documents({}):,} · kategori_hizi {kk.count_documents({}):,} belge "
      f"({time.time()-t0:.0f} s)")
