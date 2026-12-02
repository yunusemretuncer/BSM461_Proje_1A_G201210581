# -*- coding: utf-8 -*-
"""Bir akış deneyini yeniden çalıştırmadan önce izlerini siler: MongoDB koleksiyonları, Delta ham tablosu,
checkpoint. (Yoksa eski sayılar yenilerine karışır ve checkpoint eski konunun ofsetlerinden devam eder.)

  docker compose exec araclar python analiz/akis_temizle.py --deney a
"""
import argparse, sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3, MONGO_ADRES
from pymongo import MongoClient

ap = argparse.ArgumentParser(); ap.add_argument("--deney", required=True); a = ap.parse_args()
db = MongoClient(MONGO_ADRES)["haber_servis"]
silinen = [k for k in db.list_collection_names() if k.startswith(f"{a.deney}_")]
for k in silinen:
    db.drop_collection(k)
istemci, n = s3(), 0
for kova, onek in [("tablolar", f"akis_ham/{a.deney}/"), ("islenmis", f"_checkpoint/akis-{a.deney}/")]:
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        anahtarlar = [{"Key": o["Key"]} for o in sayfa.get("Contents", [])]
        for i in range(0, len(anahtarlar), 1000):
            istemci.delete_objects(Bucket=kova, Delete={"Objects": anahtarlar[i:i + 1000]})
            n += len(anahtarlar[i:i + 1000])
print(f"deney {a.deney}: {len(silinen)} Mongo koleksiyonu, {n} S3 nesnesi silindi")
