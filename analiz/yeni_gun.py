# -*- coding: utf-8 -*-
"""Z7 (Delta) deneyi için 'yeni bir gün' üretir: kitin üreticisiyle aynı davranış, aynı grup kodu,
ama tek bir tarih ve AYRI bir önek (s3://ham/haber_yeni/) — böylece ana toplu veri değişmez.

  docker compose exec araclar python analiz/yeni_gun.py --grup G201210581 --tarih 2026-12-01 --adet 214285
"""
import argparse, json, random, sys, uuid, zlib
from datetime import datetime, timedelta, timezone
sys.path.insert(0, "/kit/araclar")
from ortak import s3
from grup import veri_ayarlari, normalle
from uretici import uretec, kirlet, zaman_damgasi, saat_agirlik

ap = argparse.ArgumentParser()
ap.add_argument("--grup", required=True)
ap.add_argument("--tarih", required=True)
ap.add_argument("--adet", type=int, default=214285)
a = ap.parse_args()

kod = normalle(a.grup)
r = random.Random(zlib.crc32(f"{kod}|yeni|{a.tarih}".encode()))
olay = uretec("haber", r, kod)
saat_ag = saat_agirlik("haber", veri_ayarlari(kod, "haber"))
gun = datetime.strptime(a.tarih, "%Y-%m-%d").replace(tzinfo=timezone.utc)
satirlar = []
while len(satirlar) < a.adet:
    tr_saat = r.choices(range(24), saat_ag)[0]
    an = gun + timedelta(hours=(tr_saat - 3) % 24, seconds=r.uniform(0, 3600))
    o = olay(an)
    o["haber_id"] = "Y" + o["haber_id"][1:]          # ana veriyle çakışmasın
    satirlar.append(json.dumps({"olay_zamani": zaman_damgasi(an), **kirlet(o, r, 0.002)}, ensure_ascii=False))
istemci = s3()
eski = istemci.list_objects_v2(Bucket="ham", Prefix="haber_yeni/").get("Contents", [])
if eski:                                              # yeniden çalıştırınca veri ikiye katlanmasın
    istemci.delete_objects(Bucket="ham", Delete={"Objects": [{"Key": o["Key"]} for o in eski]})
anahtar = f"haber_yeni/tarih={a.tarih}/parca-{uuid.uuid4().hex[:8]}.jsonl"
istemci.put_object(Bucket="ham", Key=anahtar, Body=("\n".join(satirlar) + "\n").encode("utf-8"))
print(f"✓ s3://ham/{anahtar}  ({len(satirlar):,} olay)".replace(",", "."))
