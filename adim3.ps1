# BSM461 - Adim 3: akis hatti (Kafka + Spark Structured Streaming + MongoDB), watermark ve
# yeniden baslatma deneyleri, servis deposu olcumu, Elasticsearch aramasi.
#   powershell -ExecutionPolicy Bypass -File .\adim3.ps1
# Toplam ~25-30 dk. 2. adimda Spark UI ekran goruntusu istenecek.

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
$G = "G201210581"
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Spark($komut)   { docker compose exec -T spark bash -c "$komut" }
function Araclar($komut) { docker compose exec -T araclar sh -c "$komut" }
function Bekle($dosya, $sn) {
    $i = 0
    while (-not (Test-Path $dosya) -and $i -lt $sn) { Start-Sleep -Seconds 2; $i += 2 }
    if (-not (Test-Path $dosya)) { Write-Host "UYARI: $dosya $sn sn icinde olusmadi" -ForegroundColor Red }
}
function YeniKonu($ad) {
    # Konu tasarimi (Z8): 6 bolum. Hesap: tepe 240 olay/s x ~330 B = ~80 KB/s; tek bolum bunu rahat tasir,
    # bolum sayisini paralellik (6 kaynak, 12 cekirdek) ve 10 kat buyume payi belirliyor.
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $ad 2>$null | Out-Null
    Start-Sleep -Seconds 3
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $ad --partitions 6 --replication-factor 1
    docker compose exec -T kafka bash -c "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $ad > /tmp/k.txt; cat /tmp/k.txt" | Out-File -Encoding ascii "kanit\kafka-konu-$ad.txt"
}
function Deney($ad, $gec, $aciklama) {
    $konu = "haberler-$ad"
    Baslik "Deney $ad : $aciklama"
    YeniKonu $konu
    Remove-Item -ErrorAction SilentlyContinue kanit\.akis_hazir, "kanit\.akis_bitti-$ad", "kanit\akis-ilerleme-$ad.jsonl"
    Araclar "python analiz/akis_temizle.py --deney $ad"
    docker compose exec -d spark bash -c "spark-submit is/akis_haber.py --deney $ad --konu $konu --sure 330 > /kit/kanit/akis-is-$ad.log 2>&1"
    Bekle "kanit\.akis_hazir" 180
    Write-Host "-> akis isi hazir; uretici 240 sn boyunca saniyede 120 haber gonderiyor (gec orani $gec)" -ForegroundColor Yellow
    Araclar "python -u araclar/uretici.py --grup $G --sablon haber --konu $konu --hiz 120 --sure 240 --gec-orani $gec > /kit/kanit/akis-uretici-$ad.log 2>&1; tail -n 1 /kit/kanit/akis-uretici-$ad.log"
    Write-Host "-> uretici bitti; akis isinin kendini durdurmasi bekleniyor (~90 sn)" -ForegroundColor Yellow
    Bekle "kanit\.akis_bitti-$ad" 240
    Spark "spark-submit is/akis_ozet.py --deney $ad --uretici-log kanit/akis-uretici-$ad.log --not '$aciklama' > /kit/kanit/akis-ozet-$ad.log 2>&1; cat /kit/kanit/akis-ozet-$ad.txt 2>/dev/null || tail -n 20 /kit/kanit/akis-ozet-$ad.log"
}

docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor. Docker Desktop'i acip tekrar deneyin." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis up -d
if ($LASTEXITCODE -ne 0) { Write-Host "Kapsayicilar baslamadi." -ForegroundColor Red; exit 1 }

Baslik "1/6 Spark kapsayicisina pymongo kuruluyor (akis isi MongoDB'ye yazar)"
docker compose exec -T -u root spark bash -c "pip install -q pymongo==4.10.1 2>/dev/null || python3 -m pip install -q pymongo==4.10.1 || (apt-get update -qq && apt-get install -y -qq python3-pip >/dev/null && python3 -m pip install -q pymongo==4.10.1)"; docker compose exec -T spark python3 -c "import pymongo; print('pymongo', pymongo.version)"

Baslik "2/6 Deney a: kartin gec veri orani (%15)"
Write-Host "Bu deney ~6 dk surer. Akis calisirken http://localhost:4040 adresinden kaydedin:" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-akis.png : 'Structured Streaming' sekmesi -> bir sorguya tiklayin (giris hizi / islem suresi grafikleri)" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-2.png    : 'Stages' -> herhangi bir asamaya tiklayin -> 'Summary Metrics for ... Tasks' tablosu gorunsun" -ForegroundColor Yellow
Deney "a" "0.15" "kart orani: olaylarin yuzde 15i en fazla 2 dk gec"

Baslik "3/6 Deney b: gec veri orani %30"
Deney "b" "0.3" "gec orani 0.3 ile, en fazla 2 dk gec"

Baslik "4/6 Deney r: yeniden baslatma (is calisirken kill -9, sonra ayni checkpoint ile yeniden)"
YeniKonu "haberler-r"
Remove-Item -ErrorAction SilentlyContinue kanit\.akis_hazir, "kanit\.akis_bitti-r", "kanit\akis-ilerleme-r.jsonl"
Araclar "python analiz/akis_temizle.py --deney r"
docker compose exec -d spark bash -c "spark-submit is/akis_haber.py --deney r --konu haberler-r --sure 0 > /kit/kanit/akis-is-r-1.log 2>&1"
Bekle "kanit\.akis_hazir" 180
docker compose exec -d araclar sh -c "python -u araclar/uretici.py --grup $G --sablon haber --konu haberler-r --hiz 120 --sure 240 > /kit/kanit/akis-uretici-r.log 2>&1"
Write-Host "-> uretici arka planda calisiyor; 90 sn sonra akis isi oldurulecek" -ForegroundColor Yellow
Start-Sleep -Seconds 90
$oldur = docker compose exec -T spark bash is/oldur.sh akis_haber.py "deney r"
"[yeniden baslatma] uretici calisirken akis isi kill -9 ile olduruldu:`n$($oldur -join "`n")" | Out-File -Encoding utf8 kanit\akis-yeniden-baslatma.txt
$oldur
Write-Host "-> is 20 sn kapali kalacak (bu sirada olaylar Kafka'da birikiyor), sonra AYNI checkpoint ile yeniden basliyor" -ForegroundColor Yellow
Start-Sleep -Seconds 20
Remove-Item -ErrorAction SilentlyContinue kanit\.akis_hazir
docker compose exec -d spark bash -c "spark-submit is/akis_haber.py --deney r --konu haberler-r --sure 240 > /kit/kanit/akis-is-r-2.log 2>&1"
Add-Content -Encoding utf8 kanit\akis-yeniden-baslatma.txt "$(Get-Date -Format o) is yeniden baslatildi (ayni checkpoint: s3a://islenmis/_checkpoint/akis-r)"
Bekle "kanit\.akis_bitti-r" 360
Spark "spark-submit is/akis_ozet.py --deney r --uretici-log kanit/akis-uretici-r.log --not 'yeniden baslatma: 90. sn kill -9, 20 sn kapali' > /kit/kanit/akis-ozet-r.log 2>&1; cat /kit/kanit/akis-ozet-r.txt 2>/dev/null || tail -n 20 /kit/kanit/akis-ozet-r.log"

Baslik "5/6 Servis deposu (MongoDB): erisim desenleri, indekssiz / indeksli p99"
Araclar "python -u analiz/servis_olcum.py --deney a 2>&1 | tee /kit/kanit/servis_olcum.log"

Baslik "6/6 Elasticsearch: Turkce analizor / standard / asciifolding (100.000 haber)"
Araclar "python -u analiz/arama_haber.py --adet 100000 2>&1 | tee /kit/kanit/arama_haber.log"

Baslik "BITTI - Claude'a 'adim3 bitti' yazin (ekran goruntulerini kaydettiyseniz belirtin)"
