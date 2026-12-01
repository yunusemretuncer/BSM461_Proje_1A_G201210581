# BSM461 - Adim 2: depolama olcumleri, toplu hat, Delta deneyleri.
#   powershell -ExecutionPolicy Bypass -File .\adim2.ps1
# Toplam ~15-25 dk. 3. adimda Spark UI ekran goruntusu almaniz istenecek (ekrana bakin).

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
$G = "G201210581"
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Spark($komut)   { docker compose exec -T spark bash -c "$komut" }
function Araclar($komut) { docker compose exec -T araclar sh -c "$komut" }

docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor. Docker Desktop'i acip tekrar deneyin." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis up -d
if ($LASTEXITCODE -ne 0) { Write-Host "Kapsayicilar baslamadi." -ForegroundColor Red; exit 1 }

Baslik "1/5 Ortam dogrulamasi (ortam kaniti)"
Araclar "python -u araclar/dogrula.py > /kit/kanit/dogrula.txt 2>&1; cat /kit/kanit/dogrula.txt"

Baslik "2/5 Depolama olcumleri: JSON vs Parquet, 3 kodek, kirli veri, bolum anahtari (~5 dk)"
Spark "spark-submit is/olcum_depolama.py > /kit/kanit/olcum_depolama.log 2>&1; grep -E 'OLCUM|Error|Traceback' /kit/kanit/olcum_depolama.log | tail -n 60"

Baslik "3/5 Toplu is + performans deneyi + Spark UI"
Write-Host "Is bittiginde ekranda 'Spark UI acik' yazacak ve 150 sn bekleyecek." -ForegroundColor Yellow
Write-Host "O sirada tarayicida http://localhost:4040 acin ve su iki ekran goruntusunu kanit\ klasorune kaydedin:" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-1.png : 'Stages' sekmesi (butun asamalar listesi)" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-2.png : en uzun asamaya tiklayin -> 'Summary Metrics' (gorev suresi dagilimi) gorunsun" -ForegroundColor Yellow
docker compose exec -T spark bash -c "spark-submit is/toplu_is.py --perf --ui-bekle 150 2>&1 | tee /kit/kanit/toplu_is.log | grep -E 'OLCUM|-> |Spark UI|Error|Traceback'"

Baslik "4/5 Delta: yeni gun ekle, gecmis, zaman yolculugu"
Araclar "python -u analiz/yeni_gun.py --grup $G --tarih 2026-12-01 --adet 214285 2>&1 | tee /kit/kanit/yeni_gun.log"
Spark "spark-submit is/delta_deney.py --adim ekle > /kit/kanit/delta_ekle.log 2>&1; grep -vE 'WARN|Scaling row group' /kit/kanit/delta_ekle.log | tail -n 30"

Baslik "5/5 Atomik yazma deneyi: yazarken kill -9 (Parquet ve Delta)"
Spark "spark-submit is/delta_deney.py --adim hazirla > /kit/kanit/atomik_hazirla.log 2>&1; grep 'OLCUM' /kit/kanit/atomik_hazirla.log"
"" | Out-File -Encoding ascii kanit\atomik-deney.txt
foreach ($hedef in @("parquet", "delta")) {
    Remove-Item -ErrorAction SilentlyContinue kanit\.yazma_basladi
    Write-Host "-> $hedef hedefine buyuk yazma basliyor" -ForegroundColor Yellow
    docker compose exec -d spark bash -c "spark-submit is/delta_deney.py --adim yaz --hedef $hedef > /kit/kanit/atomik-yaz-$hedef.log 2>&1"
    $sayac = 0
    while (-not (Test-Path kanit\.yazma_basladi) -and $sayac -lt 180) { Start-Sleep -Seconds 1; $sayac++ }
    Start-Sleep -Seconds 8
    Write-Host "-> yazma basladiktan 8 sn sonra is oldurluyor (kill -9)" -ForegroundColor Yellow
    docker compose exec -T spark bash is/oldur.sh delta_deney.py yaz | Tee-Object -Variable oldurme
    Add-Content -Encoding utf8 kanit\atomik-deney.txt "[$hedef] yazma basladiktan 8 sn sonra kill -9:`n$($oldurme -join "`n")"
    Start-Sleep -Seconds 3
    Spark "spark-submit is/delta_deney.py --adim kontrol > /kit/kanit/atomik-kontrol-$hedef.log 2>&1; grep -E '^(Delta|Parquet)' /kit/kanit/atomik-kontrol-$hedef.log"
}
Get-Content kanit\atomik-deney.txt

Baslik "BITTI - Claude'a 'adim2 bitti' yazin (Spark UI goruntulerini kaydettiyseniz belirtin)"
