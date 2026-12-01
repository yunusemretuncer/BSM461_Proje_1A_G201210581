# BSM461 - Adim 2b: adim2'de bellek yetmeyen (OutOfMemoryError) ve hata veren parcalari yeniden calistirir.
#   powershell -ExecutionPolicy Bypass -File .\adim2b.ps1
$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Spark($komut) { docker compose exec -T spark bash -c "$komut" }
docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor. Docker Desktop'i acip tekrar deneyin." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis up -d

Baslik "1/3 Bolum anahtari olcumu (Z3)"
Spark "spark-submit is/olcum_depolama.py --bolum z3 > /kit/kanit/olcum_z3.log 2>&1; grep -E 'OLCUM|Error|Traceback' /kit/kanit/olcum_z3.log"

Baslik "2/3 Toplu is + performans deneyi + Spark UI"
Write-Host "Ekranda 'Spark UI acik' yazinca 150 sn icinde http://localhost:4040 acip kaydedin:" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-1.png : 'Stages' sekmesi" -ForegroundColor Yellow
Write-Host "  kanit\spark-ui-2.png : en uzun asamaya tiklayin -> 'Summary Metrics' gorunsun" -ForegroundColor Yellow
docker compose exec -T spark bash -c "spark-submit is/toplu_is.py --perf --ui-bekle 150 2>&1 | tee /kit/kanit/toplu_is.log | grep -E 'OLCUM|-> |Spark UI|Error|Traceback'"

Baslik "3/3 Delta: yeni gun (replaceWhere), gecmis, zaman yolculugu"
Spark "spark-submit is/delta_deney.py --adim ekle > /kit/kanit/delta_ekle.log 2>&1; grep -vE 'WARN|Scaling row group' /kit/kanit/delta_ekle.log | tail -n 25"

Baslik "BITTI - Claude'a 'adim2b bitti' yazin"
