# BSM461 Dönem Projesi · Grup G201210581 · Şablon 4 (Haber akışı analitiği)

Sakarya Üniversitesi, BSM 461 Büyük Veriye Giriş, 2026-2027 Güz, şube 1A.
Üyeler: Useme Muhammedasker (B211210558), Younes Alwakka (G201210581), Yunus Emre Tuncer (G231210045).

Bu depo, kitin [bsm461-proje-kit](https://github.com/sumeyyekaynak/bsm461-proje-kit) üzerine kurulu uçtan uca
bir haber hattıdır: Kafka → Spark Structured Streaming → MongoDB (5 sn içinde gündem alarmı) ve
S3 + Delta Lake → Spark toplu işleri → Elasticsearch (Türkçe arama). Kitin kendi README'si `KIT_README.md`'de.

## Gereksinimler

- Docker Desktop (Windows'ta WSL 2 arka ucuyla), Docker'a en az 7 GB bellek (Elasticsearch açık).
- Ölçümlerimiz: AMD Ryzen 5 7500F, 32 GB RAM, Docker'a 12 CPU / 15,5 GiB (`kanit/makine.txt`).

## Kite yaptığımız değişiklik

`docker-compose.yml` → `s3` hizmetinin komutuna `-ip.bind=0.0.0.0` eklendi. Windows/WSL 2'de SeaweedFS yalnız
kapsayıcının IP'sine bağlanıyordu, `localhost`'a soran sağlık kontrolü başarısız oluyor ve kit hiç kalkmıyordu.

## Sıfırdan çalıştırma

Bütün komutlar deponun kökünde çalışır. Windows'ta adımlar PowerShell betikleridir; her betik çıktılarını
`kanit/` altına yazar. (Betikler yalnız `docker compose` komutlarını sırayla çağırır; Linux/macOS'ta içlerindeki
komutlar aynen kullanılabilir.)

```powershell
git clone https://github.com/yunusemretuncer/BSM461_Proje_1A_G201210581.git
cd BSM461_Proje_1A_G201210581
powershell -ExecutionPolicy Bypass -File .\adim1.ps1   # ~15-25 dk ilk seferde (imaj indirme)
powershell -ExecutionPolicy Bypass -File .\adim2.ps1   # ~15 dk
powershell -ExecutionPolicy Bypass -File .\adim2b.ps1  # ~5 dk
powershell -ExecutionPolicy Bypass -File .\adim3.ps1   # ~25 dk
powershell -ExecutionPolicy Bypass -File .\adim4.ps1   # ~30 dk
powershell -ExecutionPolicy Bypass -File .\adim5.ps1   # ~5 dk
```

| Betik | Ne yapar | Rapor bölümü |
| --- | --- | --- |
| `adim1.ps1` | Kapsayıcıları başlatır, doğrular, senaryo kartı, 3.000.000 haberlik toplu veri (14 gün), kitin iskeletini bir kez çalıştırır | 1, 4, Ek A–B |
| `adim2.ps1` | `is/olcum_depolama.py` (JSON↔Parquet, 3 kodek, kirli veri, bölüm anahtarı), `is/toplu_is.py --perf`, Delta'ya yeni gün, atomik yazma deneyi | 5, 6, 7, 10 |
| `adim2b.ps1` | Adım 2'de bellek yetmeyen iki parçanın düzeltilmiş hâli + Spark UI | 6, 7, 5.3 |
| `adim3.ps1` | Akış deneyleri a (%15 geç), b (%30 geç), r (yeniden başlatma), MongoDB ve Elasticsearch ölçümleri | 8, 9 |
| `adim4.ps1` | Akış deneyi c (checkpoint yerel disk), kırılma deneyleri K1–K3, 30 günlük servis ölçek testi | 8.4, 9.1, 11 |
| `adim5.ps1` | Ortam kanıtı, Spark UI görev süresi dağılımı, Delta `OPTIMIZE` deneyi | 5.2, Ek B–C |

Elle çalıştırmak isteyenler için temel komutlar:

```bash
docker compose --profile arama --profile servis up -d
docker compose exec araclar python araclar/uretici.py --grup G201210581 --sablon haber --toplu 3000000 --gun 14
docker compose exec spark spark-submit is/toplu_is.py --perf
docker compose exec -u root spark python3 -m pip install pymongo==4.10.1      # akış işi MongoDB'ye yazar
docker compose exec spark spark-submit is/akis_haber.py --deney a --konu haberler-a --ckpt yerel --sure 330
docker compose exec araclar python araclar/uretici.py --grup G201210581 --sablon haber --konu haberler-a --hiz 120 --sure 240
docker compose exec spark spark-submit is/akis_ozet.py --deney a --uretici-log kanit/akis-uretici-a.log
```

Ham veri depoda yok: aynı grup koduyla aynı veri üretilir. Akış deneylerinin tarihleri çalıştırma gününe göre değişir.
Grafikler: `pip install matplotlib && python analiz/grafikler.py` (kanit/ altındaki CSV'lerden `kanit/grafik-*.png`).

## Dosyalar

| Yol | İçerik |
| --- | --- |
| `is/haber_ortak.py` | Şema, temizleme kuralı, Türkçe küçük harf + konu çıkarımı, ölçüm yazıcı |
| `is/toplu_is.py` | Toplu hat: temizle → Delta → T1 (kaynak × kategori, broadcast join) → T2 (saat × konu) |
| `is/olcum_depolama.py` | Z2/Z3/Z4/Z10 ölçümleri |
| `is/delta_deney.py` | Delta: yeni gün (`replaceWhere`), geçmiş, zaman yolculuğu, atomik yazma deneyi |
| `is/akis_haber.py` | Akış: Kafka → watermark 150 sn → A1 gündem alarmı, A2 kategori hızı, W30 karşılaştırma → MongoDB + Delta |
| `is/akis_ozet.py` | Akış deneyi mutabakatı: gönderilen = sayılan mı? |
| `is/optimize_deney.py` | Delta küçük dosya birleştirme deneyi |
| `is/oldur.sh` | Deneylerde Spark sürecini `kill -9` ile öldürür |
| `analiz/` | Servis (MongoDB) ve arama (Elasticsearch) ölçümleri, grafikler, akış deneyi temizliği, örnek olay okuyucu |
| `kanit/` | Bütün ölçümler (`olcumler.csv`), günlükler, `explain-*.txt`, Spark UI görüntüleri, deney özetleri |

## Yapay zekâ kullanımı

Kodun ve rapor taslaklarının büyük kısmı Claude (Anthropic) ile yazıldı; ayrıntı raporun 12. bölümünde.
