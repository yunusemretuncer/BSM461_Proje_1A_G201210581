# -*- coding: utf-8 -*-
"""Kafka konusundan ilk N olayı okuyup JSON satırları olarak yazar (veri sözlüğü ve kusur avı için).

  docker compose exec -T araclar python analiz/olay_ornegi.py --konu haberler --adet 20 --cikti kanit/ornek_olaylar.jsonl
"""
import argparse, sys, time, uuid
sys.path.insert(0, "/kit/araclar")
from ortak import KAFKA
from confluent_kafka import Consumer

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="haberler")
ap.add_argument("--adet", type=int, default=20)
ap.add_argument("--cikti", required=True)
a = ap.parse_args()

c = Consumer({"bootstrap.servers": KAFKA, "group.id": "ornek-" + uuid.uuid4().hex,
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([a.konu])
satirlar, bitis = [], time.time() + 30
while len(satirlar) < a.adet and time.time() < bitis:
    m = c.poll(1.0)
    if m is None or m.error():
        continue
    satirlar.append(f"bolum={m.partition()} ofset={m.offset()} anahtar={m.key().decode() if m.key() else None}\t"
                    + m.value().decode("utf-8"))
c.close()
with open(a.cikti, "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar) + "\n")
print(f"{len(satirlar)} olay -> {a.cikti}")
