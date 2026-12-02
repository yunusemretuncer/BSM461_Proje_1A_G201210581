# -*- coding: utf-8 -*-
"""ARAMA (Z9) — Elasticsearch, Türkçe analizör ↔ standard analizör. Kitin arama_ornek.py dosyasından türetildi.

  docker compose exec araclar python analiz/arama_haber.py --adet 100000

Veri: toplu hattın Parquet çıktısından bir gün (s3://islenmis/bicim/zstd/tarih=2026-11-30), tekrarları ve
başlığı/metni boş kayıtları atarak. AYNI belgeler üç indekse yazılır, yalnızca analizör farklıdır:
  haber_std     standard analizör (küçük harf + boşluktan böl)
  haber_tr      Türkçe: apostrophe + turkish_lowercase + turkish_stop + turkish_stemmer (kitin önerisi)
  haber_tr_kat  Türkçe + asciifolding (â→a: "zekâ" ile "zeka" aynı olsun)
"""
import argparse, json, os, sys, time
import duckdb
from elasticsearch import Elasticsearch, helpers
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_olcum import olcum_yaz, KANIT

ap = argparse.ArgumentParser()
ap.add_argument("--adet", type=int, default=100000)
ap.add_argument("--tarih", default="2026-11-30")
a = ap.parse_args()
es = Elasticsearch("http://elasticsearch:9200", request_timeout=120)

KONULAR = ["enflasyon", "faiz", "deprem", "seçim", "yapay zekâ", "transfer", "aşı", "sınav", "ihracat",
           "turizm", "konser", "iklim", "borsa", "maç", "üniversite", "hastane"]
def konu(b):
    b = b.replace("İ", "i").replace("I", "ı").lower()
    return next((k for k in KONULAR if b.startswith(k)), None)

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='bsm461'; SET s3_secret_access_key='bsm461-gizli'; SET s3_region='us-east-1';")
satirlar = con.execute(f"""
    SELECT DISTINCT olay_zamani, haber_id, kaynak, kategori, baslik, metin
    FROM 's3://islenmis/bicim/zstd/tarih={a.tarih}/*.parquet'
    WHERE haber_id IS NOT NULL AND kaynak IS NOT NULL AND kategori IS NOT NULL
      AND baslik IS NOT NULL AND metin IS NOT NULL
    ORDER BY haber_id LIMIT {a.adet}""").fetchall()
belgeler = [dict(zip(["olay_zamani", "haber_id", "kaynak", "kategori", "baslik", "metin"], r)) for r in satirlar]
for b in belgeler:
    b["konu"] = konu(b["baslik"])
print(f"{len(belgeler):,} haber okundu ({a.tarih})")

TR = ["apostrophe", "turkish_lowercase", "turkish_stop", "turkish_stemmer"]
ANALIZOR = {"haber_std": {"type": "standard"},
            "haber_tr": {"type": "custom", "tokenizer": "standard", "filter": TR},
            "haber_tr_kat": {"type": "custom", "tokenizer": "standard", "filter": TR + ["asciifolding"]}}
FILTRE = {"turkish_lowercase": {"type": "lowercase", "language": "turkish"},
          "turkish_stop": {"type": "stop", "stopwords": "_turkish_"},
          "turkish_stemmer": {"type": "stemmer", "language": "turkish"}}
olcum = []
for ind, analizor in ANALIZOR.items():
    if es.indices.exists(index=ind):
        es.indices.delete(index=ind)
    es.indices.create(index=ind, settings={"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1",
                      "analysis": {"analyzer": {"metin_analiz": analizor}, "filter": FILTRE}},
                      mappings={"dynamic": "strict", "properties": {
                          "olay_zamani": {"type": "date"}, "haber_id": {"type": "keyword"},
                          "kaynak": {"type": "keyword"}, "kategori": {"type": "keyword"}, "konu": {"type": "keyword"},
                          "baslik": {"type": "text", "analyzer": "metin_analiz"},
                          "metin": {"type": "text", "analyzer": "metin_analiz"}}})
    t0 = time.perf_counter()
    ok, _ = helpers.bulk(es, ({"_index": ind, "_id": b["haber_id"], "_source": b} for b in belgeler), chunk_size=2000)
    es.indices.put_settings(index=ind, settings={"refresh_interval": "1s"})
    es.indices.refresh(index=ind)
    sure = time.perf_counter() - t0
    boyut = es.indices.stats(index=ind)["indices"][ind]["total"]["store"]["size_in_bytes"]
    olcum.append(("Z9", f"{ind}: indeksleme süresi / hız", f"{sure:.1f} / {ok/sure:,.0f}", "s / belge·s⁻¹", 1, f"{ok} belge"))
    olcum.append(("Z9", f"{ind}: indeks boyutu", boyut, "bayt", 1, "1 shard, 0 kopya"))
    print(f"  {ind}: {ok:,} belge, {sure:.1f} s, {boyut/2**20:.1f} MiB")

SORGULAR = ["ihracat", "ihracatımızdan", "enflasyonlarından", "depremlerden", "seçimlerin",
            "üniversitelerimizin", "hastanelerde", "aşıların", "yapay zeka", "yapay zekâ"]
rapor = ["SORGU                   | " + " | ".join(f"{i:>13}" for i in ANALIZOR) + " | analizör çıktısı (std → tr → tr_kat)"]
for s in SORGULAR:
    sayi, belirtec = [], []
    for ind in ANALIZOR:
        r = es.search(index=ind, query={"match": {"metin": {"query": s, "operator": "and"}}}, size=0, track_total_hits=True)
        sayi.append(r["hits"]["total"]["value"])
        belirtec.append(" ".join(t["token"] for t in es.indices.analyze(index=ind, analyzer="metin_analiz", text=s)["tokens"]))
    rapor.append(f"{s:<23} | " + " | ".join(f"{n:>13,}" for n in sayi) + " | " + "  →  ".join(belirtec))
    olcum.append(("Z9", f"'{s}' sonuç sayısı (std / tr / tr_kat)", " / ".join(map(str, sayi)), "belge", 1, f"metin alanı, {len(belgeler)} belge"))

# Doğruluk denetimi: 'ihracatımızdan' aramasının bulduğu belgeler gerçekten 'ihracat' kökünü içeriyor mu?
r = es.search(index="haber_tr", query={"match": {"metin": "ihracatımızdan"}}, size=200)
ilgili = sum("ihracat" in h["_source"]["metin"].lower() for h in r["hits"]["hits"])
rapor.append(f"\nhaber_tr 'ihracatımızdan' ilk 200 sonucun {ilgili}'ü metninde 'ihracat' geçiyor (kesinlik denetimi)")
olcum.append(("Z9", "haber_tr 'ihracatımızdan' ilk 200 sonuçta ilgili", ilgili, "belge", 1, "metinde 'ihracat' alt dizgisi"))

# Gecikme: aynı arama 50 kez
for ind in ["haber_std", "haber_tr"]:
    s = []
    for _ in range(50):
        t0 = time.perf_counter(); es.search(index=ind, query={"match": {"metin": "enflasyonlarından"}}, size=10)
        s.append((time.perf_counter() - t0) * 1000)
    s.sort()
    olcum.append(("Z9", f"{ind}: arama gecikmesi p50 / p95", f"{s[25]:.1f} / {s[47]:.1f}", "ms", 50, "match metin, ilk 10"))

# Toplama sorgusu: kaynak başına haber, saatlik dağılım ve en sık konu
t0 = time.perf_counter()
top = es.search(index="haber_tr", size=0, aggs={
    "kaynak": {"terms": {"field": "kaynak", "size": 10}, "aggs": {"konu": {"terms": {"field": "konu", "size": 1}}}},
    "saat": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1h", "time_zone": "+03:00"}}})
t_top = (time.perf_counter() - t0) * 1000
rapor.append(f"\nTOPLAMA (haber_tr, {t_top:.0f} ms): kaynak başına haber ve en sık konusu")
for b in top["aggregations"]["kaynak"]["buckets"]:
    k = b["konu"]["buckets"][0] if b["konu"]["buckets"] else {"key": "-", "doc_count": 0}
    rapor.append(f"  {b['key']:<15} {b['doc_count']:>7,}   en sık konu: {k['key']} ({k['doc_count']:,})")
rapor.append("saatlik (TR saati): " + ", ".join(f"{b['key_as_string'][11:13]}:{b['doc_count']}"
                                                  for b in top["aggregations"]["saat"]["buckets"]))
olcum.append(("Z9", "toplama sorgusu süresi (terms+date_histogram)", round(t_top, 1), "ms", 1, "haber_tr"))
metin = "\n".join(rapor)
print(metin)
open(os.path.join(KANIT, "arama-sonuclari.txt"), "w", encoding="utf-8").write(metin + "\n")
olcum_yaz(olcum)
