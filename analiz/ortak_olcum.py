# -*- coding: utf-8 -*-
"""Spark'sız araçlar (araclar kapsayıcısı) için ölçüm yazıcı — is/haber_ortak.olcum_yaz ile aynı biçim."""
import csv, os, time
KANIT = os.environ.get("BSM_KANIT", "/kit/kanit")


def olcum_yaz(satirlar):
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
