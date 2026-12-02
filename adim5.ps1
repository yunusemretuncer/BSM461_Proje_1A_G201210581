# BSM461 - Adim 5 (son): ortam kaniti, Spark UI gorev suresi dagilimi, kucuk dosya (OPTIMIZE) deneyi.
#   powershell -ExecutionPolicy Bypass -File .\adim5.ps1
# ~5 dk. 2. adimda betik DURUR ve ekran goruntusu bekler.

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Spark($komut)   { docker compose exec -T spark bash -c "$komut" }
function Araclar($komut) { docker compose exec -T araclar sh -c "$komut" }

docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis up -d

Baslik "1/3 Ortam dogrulamasi"
Araclar "python -u araclar/dogrula.py > /kit/kanit/dogrula.txt 2>&1; cat /kit/kanit/dogrula.txt"
Write-Host "Bu pencerenin ekran goruntusunu kanit\ortam.png olarak kaydedin (Windows + Shift + S)." -ForegroundColor Magenta

Baslik "2/3 Toplu is + Spark UI (gorev suresi dagilimi)"
docker compose exec -d spark bash -c "spark-submit is/toplu_is.py --ui-bekle 600 > /kit/kanit/toplu_is_son.log 2>&1"
Write-Host "Toplu is basladi (~40 sn). Sonra http://127.0.0.1:4040 acin:" -ForegroundColor Magenta
Write-Host "  'Stages' -> en uzun suren asamanin 'Description' baglantisina tiklayin ->" -ForegroundColor Magenta
Write-Host "  asagi kaydirin: 'Summary Metrics for N Completed Tasks' tablosu gorunsun -> kanit\spark-ui-2.png" -ForegroundColor Magenta
Read-Host "Goruntuyu kaydettikten sonra Enter'a basin"
docker compose exec -T spark bash is/oldur.sh toplu_is.py | Out-Null

Baslik "3/3 Kucuk dosya deneyi: Delta OPTIMIZE oncesi / sonrasi"
Spark "spark-submit is/optimize_deney.py > /kit/kanit/optimize_deney.log 2>&1; grep -E 'OLCUM|Error|Traceback' /kit/kanit/optimize_deney.log"

Baslik "BITTI - Claude'a 'adim5 bitti' yazin"
