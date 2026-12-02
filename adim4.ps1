# BSM461 - Adim 4: checkpoint yeri deneyi (S3 / yerel disk), kirilma deneyleri (Z11), servis olcek testi.
#   powershell -ExecutionPolicy Bypass -File .\adim4.ps1
# Toplam ~30 dk. 1. adimda betik DURUP ekran goruntusu bekler (Enter'a basinca devam eder).

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
$G = "G201210581"
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Not($t) { Write-Host $t -ForegroundColor Yellow; Add-Content -Encoding utf8 kanit\kirilma-deneyi.log "$(Get-Date -Format o)  $t" }
function Spark($komut)   { docker compose exec -T spark bash -c "$komut" }
function Araclar($komut) { docker compose exec -T araclar sh -c "$komut" }
function Bekle($dosya, $sn) {
    $i = 0
    while (-not (Test-Path $dosya) -and $i -lt $sn) { Start-Sleep -Seconds 2; $i += 2 }
    if (-not (Test-Path $dosya)) { Write-Host "UYARI: $dosya $sn sn icinde olusmadi" -ForegroundColor Red }
}
function YeniKonu($ad) {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $ad 2>$null | Out-Null
    Start-Sleep -Seconds 3
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $ad --partitions 6 --replication-factor 1
}
function Baslat($ad, $ckpt, $sure) {
    YeniKonu "haberler-$ad"
    Remove-Item -ErrorAction SilentlyContinue kanit\.akis_hazir, "kanit\.akis_bitti-$ad", "kanit\akis-ilerleme-$ad.jsonl"
    Araclar "python analiz/akis_temizle.py --deney $ad"
    Spark "rm -rf /tmp/ckpt/akis-$ad"
    docker compose exec -d spark bash -c "spark-submit is/akis_haber.py --deney $ad --konu haberler-$ad --ckpt $ckpt --sure $sure > /kit/kanit/akis-is-$ad.log 2>&1"
    Bekle "kanit\.akis_hazir" 180
}
function Uretici($ad, $hiz, $sure) {
    docker compose exec -d araclar sh -c "python -u araclar/uretici.py --grup $G --sablon haber --konu haberler-$ad --hiz $hiz --sure $sure > /kit/kanit/akis-uretici-$ad.log 2>&1"
}
function Ozet($ad, $aciklama) {
    Spark "spark-submit is/akis_ozet.py --deney $ad --uretici-log kanit/akis-uretici-$ad.log --not '$aciklama' > /kit/kanit/akis-ozet-$ad.log 2>&1; cat /kit/kanit/akis-ozet-$ad.txt 2>/dev/null || tail -n 25 /kit/kanit/akis-ozet-$ad.log"
}

docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis up -d
docker compose exec -T -u root spark bash -c "python3 -c 'import pymongo' 2>/dev/null || python3 -m pip install -q pymongo==4.10.1"
"" | Out-File -Encoding ascii kanit\kirilma-deneyi.log

Baslik "1/5 Deney c: deney a'nin aynisi, ama checkpoint kapsayicinin YEREL diskinde (S3 degil)"
Baslat "c" "yerel" 330
Uretici "c" 120 240
Write-Host ""
Write-Host "!!! SIMDI EKRAN GORUNTUSU (akis 4 dk calisacak) - tarayicida http://localhost:4040 :" -ForegroundColor Magenta
Write-Host "  1) 'Structured Streaming' sekmesi -> 'a1' sorgusunun Run ID'sine tiklayin -> grafikler gorunsun" -ForegroundColor Magenta
Write-Host "     kaydedin: kanit\spark-ui-akis.png" -ForegroundColor Magenta
Write-Host "  2) 'Stages' sekmesi -> listedeki herhangi bir asamanin 'Description' baglantisina tiklayin ->" -ForegroundColor Magenta
Write-Host "     sayfayi asagi kaydirin, 'Summary Metrics for N Completed Tasks' tablosu gorunsun" -ForegroundColor Magenta
Write-Host "     kaydedin: kanit\spark-ui-2.png" -ForegroundColor Magenta
Read-Host "Iki goruntuyu kaydettikten sonra Enter'a basin"
Bekle "kanit\.akis_bitti-c" 360
Ozet "c" "checkpoint yerel disk, digerleri deney a ile ayni"

Baslik "2/5 Kirilma K1: akis calisirken Kafka durduruluyor (45 sn)"
Baslat "k1" "yerel" 420
Uretici "k1" 120 300
Start-Sleep -Seconds 60
Not "K1: docker compose stop kafka (uretici ve akis isi calisiyor)"
docker compose stop kafka
Start-Sleep -Seconds 45
Not "K1: docker compose start kafka"
docker compose start kafka
Start-Sleep -Seconds 15
docker compose exec -T araclar sh -c "tail -n 5 /kit/kanit/akis-uretici-k1.log" | Tee-Object -Variable u1
Not "K1: uretici gunlugunun sonu (Kafka acildiktan 15 sn sonra): $($u1 -join ' / ')"
Bekle "kanit\.akis_bitti-k1" 420
docker compose exec -T spark bash -c "grep -iE 'error|exception|SORGU HATASI' /kit/kanit/akis-is-k1.log | head -n 8" | Tee-Object -Variable h1
Not "K1: akis isinin hata satirlari: $($h1 -join ' / ')"
Ozet "k1" "kirilma: 60. sn Kafka 45 sn durduruldu"

Baslik "3/5 Kirilma K2: tepe yuk - kartin tepe carpani 2x (240/s) ve 5x (600/s)"
Baslat "k2" "yerel" 300
Uretici "k2" 240 100
Start-Sleep -Seconds 105
Not "K2: 240/s bitti, 600/s basliyor"
docker compose exec -d araclar sh -c "python -u araclar/uretici.py --grup $G --sablon haber --konu haberler-k2 --hiz 600 --sure 100 > /kit/kanit/akis-uretici-k2b.log 2>&1"
Bekle "kanit\.akis_bitti-k2" 360
Spark "spark-submit is/akis_ozet.py --deney k2 --uretici-log kanit/akis-uretici-k2.log kanit/akis-uretici-k2b.log --not 'kirilma: 100 sn 240/s + 100 sn 600/s' > /kit/kanit/akis-ozet-k2.log 2>&1; cat /kit/kanit/akis-ozet-k2.txt 2>/dev/null || tail -n 25 /kit/kanit/akis-ozet-k2.log"

Baslik "4/5 Kirilma K3: Delta'ya buyuk yazma surerken S3 durduruluyor"
Spark "spark-submit is/delta_deney.py --adim hazirla > /kit/kanit/k3_hazirla.log 2>&1; grep OLCUM /kit/kanit/k3_hazirla.log"
Remove-Item -ErrorAction SilentlyContinue kanit\.yazma_basladi
docker compose exec -d spark bash -c "spark-submit is/delta_deney.py --adim yaz --hedef delta > /kit/kanit/k3-yaz.log 2>&1"
Bekle "kanit\.yazma_basladi" 180
Start-Sleep -Seconds 6
Not "K3: docker compose stop s3 (Delta yazma suruyor)"
docker compose stop s3
Start-Sleep -Seconds 40
docker compose exec -T spark bash -c "grep -iE 'exception|error' /kit/kanit/k3-yaz.log | head -n 5" | Tee-Object -Variable h3
Not "K3: yazma isinin hata satirlari (S3 kapaliyken): $($h3 -join ' / ')"
Not "K3: docker compose start s3"
docker compose start s3
Start-Sleep -Seconds 25
docker compose exec -T spark bash -c "tail -n 3 /kit/kanit/k3-yaz.log" | Tee-Object -Variable s3son
Not "K3: yazma isinin son satirlari: $($s3son -join ' / ')"
Spark "bash is/oldur.sh delta_deney.py yaz >/dev/null; spark-submit is/delta_deney.py --adim kontrol > /kit/kanit/k3-kontrol.log 2>&1; grep -E '^(Delta|Parquet)' /kit/kanit/k3-kontrol.log" | Tee-Object -Variable k3
Not "K3: S3 geri geldikten sonra tablolar: $($k3 -join ' / ')"

Baslik "5/5 Servis deposu olcek testi: 30 gunluk (sentetik) pencere belgesi, indekssiz / indeksli"
Araclar "python -u analiz/servis_olcek_hazirla.py --kaynak a --gun 30 2>&1 | tee /kit/kanit/servis_olcek_hazirla.log"
Araclar "python -u analiz/servis_olcum.py --deney olcek30 --tekrar 200 2>&1 | tee /kit/kanit/servis_olcum_olcek30.log"

Baslik "BITTI - Claude'a 'adim4 bitti' yazin"
