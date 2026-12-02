# -*- coding: utf-8 -*-
"""Rapor grafikleri (Z10 + diğer bölümler) — kanit/ altındaki ölçüm ve sonuç CSV'lerinden PNG üretir.

  python analiz/grafikler.py            (deponun kökünde; matplotlib gerekir: pip install matplotlib)
  python analiz/grafikler.py --kanit <klasör> --cikti <klasör>

Her grafiğin verisi bir CSV'den ya da kanit/olcumler.csv'deki bir satırdan gelir; elle girilmiş sayı yoktur.
"""
import argparse, csv, json, os, re, statistics
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ap = argparse.ArgumentParser()
ap.add_argument("--kanit", default="kanit")
ap.add_argument("--cikti", default="kanit")
a = ap.parse_args()
K = lambda f: os.path.join(a.kanit, f)

# Renk: tek seri = mavi; iki seri = mavi + turuncu; büyüklük = tek tonlu mavi rampa. Metin gri/siyah.
MAVI, TURUNCU, YESIL_MAVI = "#257de0", "#f47230", "#00b894"
METIN, IKINCIL, IZGARA = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": IZGARA,
                     "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL,
                     "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 10,
                     "axes.titleweight": "bold", "axes.titlecolor": METIN, "axes.titlelocation": "left"})


def tr(metin):
    """1,234.5 → 1.234,5 (Türkçe sayı biçimi)."""
    return metin.replace(",", "\0").replace(".", ",").replace("\0", ".")


def kaydet(fig, ad):
    yol = os.path.join(a.cikti, ad)
    fig.savefig(yol, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("  ->", yol)


def olcum(desen, bilesen=None, son=True):
    """olcumler.csv'de 'olcum' alanı desene uyan satır(lar). Aynı ölçüm birden çok kez alındıysa sonuncusu."""
    bulunan = [r for r in csv.DictReader(open(K("olcumler.csv"), encoding="utf-8"))
               if re.search(desen, r["olcum"]) and (bilesen is None or r["bilesen"] == bilesen)]
    if not bulunan:
        raise SystemExit(f"olcumler.csv'de bulunamadı: {desen}")
    return bulunan[-1] if son else bulunan


def izgara(ax, eksen="y"):
    ax.grid(axis=eksen, color=IZGARA, linewidth=0.8)
    ax.set_axisbelow(True)


def yatay_cubuk(ax, etiketler, degerler, renk=MAVI, bicim="{:,.0f}"):
    y = range(len(etiketler))[::-1]
    ax.barh(list(y), degerler, height=0.55, color=renk, edgecolor="white", linewidth=1)
    ax.set_yticks(list(y)); ax.set_yticklabels(etiketler)
    m = max(degerler)
    for yi, d in zip(y, degerler):
        ax.text(d + m * 0.01, yi, tr(bicim.format(d)), va="center", color=METIN, fontsize=8)
    ax.set_xlim(0, m * 1.18)
    izgara(ax, "x")


# ── Şekil 1 · T1: kaynak başına haber payı ─────────────────────────────────
t1 = list(csv.DictReader(open(K("t1_kaynak_ozet.csv"), encoding="utf-8")))
fig, ax = plt.subplots(figsize=(6.2, 2.6))
yatay_cubuk(ax, [f"{r['kaynak']} ({r['tur']})" for r in t1], [float(r["kaynak_payi"]) for r in t1], bicim="%{:.1f}")
ax.set_xlabel("toplam haberin yüzdesi (14 gün, 2.989.157 temiz haber)")
ax.set_title("T1 · Haberlerin neredeyse yarısı tek kaynaktan geliyor")
kaydet(fig, "grafik-t1-kaynak-payi.png")

# ── Şekil 2 · T1: kaynak × kategori payı (ısı haritası) ────────────────────
kk = list(csv.DictReader(open(K("t1_kaynak_kategori.csv"), encoding="utf-8")))
kaynaklar = [r["kaynak"] for r in t1]
kategoriler = sorted({r["kategori"] for r in kk})
M = [[next((float(r["kategori_payi"]) for r in kk if r["kaynak"] == s and r["kategori"] == c), 0.0)
      for c in kategoriler] for s in kaynaklar]
fig, ax = plt.subplots(figsize=(6.6, 2.9))
im = ax.imshow(M, cmap="Blues", vmin=0, vmax=70, aspect="auto")
ax.set_xticks(range(len(kategoriler))); ax.set_xticklabels(kategoriler, rotation=30, ha="right")
ax.set_yticks(range(len(kaynaklar))); ax.set_yticklabels(kaynaklar)
for i, satir in enumerate(M):
    for j, d in enumerate(satir):
        ax.text(j, i, f"{d:.0f}", ha="center", va="center", fontsize=7.5, color="white" if d > 40 else METIN)
for s in ax.spines.values():
    s.set_visible(False)
ax.tick_params(length=0)
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02); cb.set_label("kaynağın haberlerindeki pay (%)")
cb.outline.set_visible(False)
ax.set_title("T1 · Ajanslar ve portal tek kategoriye yoğunlaşıyor (%65), gazeteler dağıtıyor")
kaydet(fig, "grafik-t1-kaynak-kategori.png")

# ── Şekil 3 · T2: gündemin seyri — bir günün saat × konu payı ──────────────
sk = list(csv.DictReader(open(K("t2_saat_konu.csv"), encoding="utf-8")))
gun = "2026-11-25"
konular = sorted({r["konu"] for r in sk if r["konu"]})
S = [[next((float(r["pay"]) for r in sk if r["tarih_tr"] == gun and int(r["saat_tr"]) == h and r["konu"] == k), 0.0)
      for h in range(24)] for k in konular]
fig, ax = plt.subplots(figsize=(7.0, 3.6))
im = ax.imshow(S, cmap="Blues", vmin=0, vmax=30, aspect="auto")
ax.set_yticks(range(len(konular))); ax.set_yticklabels(konular, fontsize=7.5)
ax.set_xticks(range(0, 24, 3)); ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)])
for x in range(3, 24, 3):
    ax.axvline(x - 0.5, color="white", linewidth=2)
for s in ax.spines.values():
    s.set_visible(False)
ax.tick_params(length=0)
ax.set_xlabel(f"Türkiye saati ({gun})")
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02); cb.set_label("o saatteki haberlerin payı (%)")
cb.outline.set_visible(False)
ax.set_title("T2 · Gündem 3 saatte bir değişiyor: her blokta iki konu haberlerin ~%46'sı")
kaydet(fig, "grafik-t2-gundem.png")

# ── Şekil 4 · T2: günün saatine göre haber yoğunluğu ───────────────────────
sy = list(csv.DictReader(open(K("t2_saat_yogunluk.csv"), encoding="utf-8")))
fig, ax = plt.subplots(figsize=(6.2, 2.5))
saat = [int(r["saat_tr"]) for r in sy]; ort = [float(r["gunluk_ort_haber"]) for r in sy]
ax.plot(saat, ort, color=MAVI, linewidth=2, marker="o", markersize=3.5)
tepe = max(range(24), key=lambda i: ort[i]); dip = min(range(24), key=lambda i: ort[i])
ax.annotate(tr(f"tepe {saat[tepe]:02d}:00 · {ort[tepe]:,.0f}"), (saat[tepe], ort[tepe]),
            xytext=(8, 4), textcoords="offset points", color=METIN, fontsize=8)
ax.annotate(tr(f"dip {saat[dip]:02d}:00 · {ort[dip]:,.0f}"), (saat[dip], ort[dip]),
            xytext=(-10, 12), textcoords="offset points", color=METIN, fontsize=8)
ax.set_xticks(range(0, 24, 3)); ax.set_xticklabels([f"{h:02d}" for h in range(0, 24, 3)])
ax.set_xlabel("Türkiye saati"); ax.set_ylabel("saatlik haber (14 gün ort.)")
ax.set_ylim(0, max(ort) * 1.15); izgara(ax)
ax.set_title(f"T2 · Gündüz tepe, gece dibin {ort[tepe]/ort[dip]:.0f} katı")
kaydet(fig, "grafik-t2-saat-yogunluk.png")

# ── Şekil 5 · Z2: dosya biçimi — boyut ─────────────────────────────────────
json_b = float(olcum(r"ham JSON toplam boyut")["deger"])
bicim = [("JSON (ham)", json_b)] + [(f"Parquet {k}", float(olcum(rf"Parquet {k} boyut")["deger"]))
                                     for k in ["snappy", "zstd", "gzip"]]
fig, ax = plt.subplots(figsize=(6.2, 2.2))
yatay_cubuk(ax, [b[0] for b in bicim], [b[1] / 2**20 for b in bicim], bicim="{:,.0f} MiB")
ax.set_xlabel("3.000.000 haber, 14 gün — diskteki boyut (MiB)")
ax.set_title("Z2 · Parquet, JSON'un %6–13'ü kadar yer tutuyor")
kaydet(fig, "grafik-z2-boyut.png")

# ── Şekil 6 · Z2: aynı sorgunun süresi ─────────────────────────────────────
def tek_tek(r):
    return json.loads(re.search(r"\[(.*?)\]", r["not"]).group(0))
sorg = [("JSON", tek_tek(olcum(r"^sorgu süresi JSON$")))] + \
       [(f"Parquet {k}", tek_tek(olcum(rf"^sorgu süresi Parquet {k}$"))) for k in ["snappy", "zstd", "gzip"]]
fig, ax = plt.subplots(figsize=(6.2, 2.2))
yatay_cubuk(ax, [s[0] for s in sorg], [statistics.median(s[1]) for s in sorg], bicim="{:.2f} s")
ax.set_xlabel("'ekonomi kategorisinde kaynak başına haber' sorgusu — 3 çalıştırmanın medyanı (s)")
ax.set_title("Z2 · Aynı sorgu Parquet'te 6–9 kat hızlı (2/6 sütun okunuyor, filtre aşağı itiliyor)")
kaydet(fig, "grafik-z2-sorgu.png")

# ── Şekil 7 · Z3: bölüm anahtarı dengesi ───────────────────────────────────
z3 = list(csv.DictReader(open(K("z3_anahtar_dengesi.csv"), encoding="utf-8")))
fig, ax = plt.subplots(figsize=(6.2, 2.6))
yatay_cubuk(ax, [r["anahtar"] for r in z3], [float(r["en_dolu_bolum_bolu_ortalama"]) for r in z3],
            bicim="{:.2f}×")
ax.axvline(1, color=IKINCIL, linewidth=1, linestyle="--")
ax.set_xlabel("en dolu bölüm ÷ ortalama bölüm (8 bölüm; 1,0 = kusursuz denge)")
ax.set_title("Z3 · 'kaynak' anahtarı 4,18× sıcak nokta; tuzlama 1,64×'e indiriyor")
kaydet(fig, "grafik-z3-anahtar.png")

# ── Şekil 8 · Z5: join stratejisi ──────────────────────────────────────────
perf = [("broadcast, 8 bölüm", "broadcast_8bolum"), ("sort-merge, 8 bölüm", "sortmerge_8bolum"),
        ("broadcast, 200 bölüm", "broadcast_200bolum")]
fig, ax = plt.subplots(figsize=(6.2, 1.9))
yatay_cubuk(ax, [p[0] for p in perf], [statistics.mean(tek_tek(olcum(rf"T1 süresi — {p[1]}"))) for p in perf],
            bicim="{:.2f} s")
ax.set_xlabel("T1 sorgusu (join + groupBy + pencere) — 3 çalıştırmanın ortalaması (s)")
ax.set_title("Z5 · Broadcast join, sort-merge'den 2,8× hızlı (bir Exchange + Sort kalkıyor)")
kaydet(fig, "grafik-z5-join.png")

# ── Şekil 9 · Z8: watermark deneyi ─────────────────────────────────────────
def ozet(d):
    t = open(K(f"akis-ozet-{d}.txt"), encoding="utf-8").read()
    sayi = lambda desen: int(re.search(desen, t).group(1).replace(",", ""))
    return {"tekil": sayi(r"temiz ve tekil haber\s*:\s*([\d,]+)"),
            "e150": sayi(r"watermark 150 sn.*?eksik: (-?[\d,]+)"),
            "e30": sayi(r"watermark 30 sn.*?eksik: (-?[\d,]+)"),
            "p50": sayi(r"a1 (\d+)/\d+ ·"), "p95": sayi(r"a1 \d+/(\d+) ·")}
oa, ob = ozet("a"), ozet("b")
fig, ax = plt.subplots(figsize=(6.2, 2.4))
x = [0, 1]; g = 0.36
for i, (ad, anahtar, renk) in enumerate([("watermark 150 sn (seçilen)", "e150", MAVI), ("watermark 30 sn", "e30", TURUNCU)]):
    deg = [100 * o[anahtar] / o["tekil"] for o in (oa, ob)]
    xs = [xi + (i - 0.5) * g for xi in x]
    ax.bar(xs, deg, width=g * 0.92, color=renk, edgecolor="white", label=ad)
    for xi, d, o in zip(xs, deg, (oa, ob)):
        ax.text(xi, d + 0.6, tr(f"%{d:.1f}\n({o[anahtar]:,})"), ha="center", fontsize=7.5, color=METIN)
ax.set_xticks(x); ax.set_xticklabels(["deney a: %15 geç (kart)", "deney b: %30 geç"])
ax.set_ylabel("sayıma girmeyen olay (%)"); ax.set_ylim(0, 32); izgara(ax)
ax.legend(frameon=False, loc="upper left", fontsize=8)
ax.set_title("Z8 · 150 sn watermark hiç olay kaçırmıyor; 30 sn geç olayların çoğunu atıyor")
kaydet(fig, "grafik-z8-watermark.png")

# ── Şekil 10 · Z8: checkpoint yeri ve yığın süresi ─────────────────────────
def yiginlar(d):
    s = [json.loads(l) for l in open(K(f"akis-ilerleme-{d}.jsonl"), encoding="utf-8")]
    return [x["sure_ms"] / 1000 for x in s if x["sorgu"] == "a1" and x["girdi"] > 0]
ya, yc = yiginlar("a"), yiginlar("c")
fig, ax = plt.subplots(figsize=(6.2, 2.5))
ax.plot(range(1, len(ya) + 1), ya, color=TURUNCU, linewidth=2, label=f"checkpoint S3'te (deney a, {len(ya)} yığın)")
ax.plot(range(1, len(yc) + 1), yc, color=MAVI, linewidth=2, label=f"checkpoint yerel diskte (deney c, {len(yc)} yığın)")
ax.axhline(5, color=IKINCIL, linestyle="--", linewidth=1)
ax.text(len(yc), 5.2, "kartın uyarı sınırı 5 sn", ha="right", fontsize=7.5, color=IKINCIL)
ax.set_xlabel("yığın sırası (aynı 240 sn'lik akış)"); ax.set_ylabel("a1 yığın süresi (s)"); izgara(ax)
ax.legend(frameon=False, fontsize=8, loc="upper right")
ax.set_title(tr(f"Z8 · Checkpoint S3'ten yerel diske: yığın p50 {oa['p50']/1000:.1f} s → {ozet('c')['p50']/1000:.2f} s"))
kaydet(fig, "grafik-z8-checkpoint.png")

# ── Şekil 11 · Z6: servis deposu, 30 günlük ölçekte p99 ────────────────────
sat = [r for r in olcum(r"p50/p95/p99", "Z6", son=False) if "olcek30" in r["not"]]
adlar = ["S1 gündem şimdi", "S2 konu son 1 saat", "S3 kategori hızı 30 dk"]
p99 = lambda ad, et: float(next(r for r in sat if r["olcum"].startswith(ad) and f"({et})" in r["olcum"])["deger"].split(" / ")[2])
fig, ax = plt.subplots(figsize=(6.2, 2.4))
x = range(len(adlar)); g = 0.36
for i, (et, renk) in enumerate([("indekssiz", TURUNCU), ("indeksli", MAVI)]):
    d = [p99(ad, et) for ad in adlar]
    xs = [xi + (i - 0.5) * g for xi in x]
    ax.bar(xs, d, width=g * 0.92, color=renk, edgecolor="white", label=et)
    for xi, v in zip(xs, d):
        ax.text(xi, v * 1.15, f"{v:g} ms".replace(".", ","), ha="center", fontsize=7.5, color=METIN)
ax.set_yscale("log"); ax.set_ylim(0.1, 2000)
ax.axhline(50, color=IKINCIL, linestyle="--", linewidth=1); ax.text(1.5, 60, "kartın sınırı p99 ≤ 50 ms", ha="center", fontsize=7.5, color=IKINCIL)
ax.set_xticks(list(x)); ax.set_xticklabels(adlar); ax.set_ylabel("p99 gecikme (ms, log)"); izgara(ax)
ax.legend(frameon=False, fontsize=8, loc="upper left", ncol=2)
ax.set_title("Z6 · 30 günlük veride (1,04 M belge) indekssiz sorgu sınırı aşıyor")
kaydet(fig, "grafik-z6-servis.png")
print("bitti")
