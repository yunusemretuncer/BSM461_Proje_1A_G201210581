# BSM461 - Adim 1: kiti kur, dogrula, veriyi tani, toplu veriyi uret.
# Calistirma (deponun kokunde, PowerShell):
#   powershell -ExecutionPolicy Bypass -File .\adim1.ps1
# Butun ciktilar kanit\ klasorune yazilir. Docker Desktop acik olmali.

$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
$G = "G201210581"; $S = "haber"
function Baslik($t) { Write-Host "`n===== $t =====" -ForegroundColor Cyan }
function Araclar($komut) { docker compose exec -T araclar sh -c "$komut" }
function Spark($komut)   { docker compose exec -T spark bash -c "$komut" }

docker info *> $null
if ($LASTEXITCODE -ne 0) { Write-Host "Docker calismiyor. Docker Desktop'i acin, sol altta 'Engine running' yazana kadar bekleyin, sonra tekrar calistirin." -ForegroundColor Red; exit 1 }

Baslik "1/7 Kapsayicilar baslatiliyor (ilk seferde 5-15 dk imaj indirir)"
$P = @("--profile","arama","--profile","servis")
for ($i = 1; $i -le 3; $i++) {
  Write-Host "imaj indirme denemesi $i/3"
  docker compose @P pull --ignore-buildable
  if ($LASTEXITCODE -eq 0) { break }
  Start-Sleep -Seconds 10
}
docker compose @P build
docker compose @P up -d
if ($LASTEXITCODE -ne 0) { Write-Host "Kapsayicilar baslamadi; yukaridaki hatayi Claude'a yapistirin." -ForegroundColor Red; exit 1 }
docker compose --profile arama --profile servis ps

Baslik "2/7 Dogrulama (cekirdek + Spark)"
Araclar "python -u araclar/dogrula.py 2>&1 | tee /kit/kanit/dogrula.txt"
Spark  "spark-submit is/dogrula_spark.py 2>&1 | tee /kit/kanit/dogrula_spark.txt"

Baslik "3/7 Makine ve surum bilgisi"
$cpu = (Get-CimInstance Win32_Processor | Select-Object -First 1).Name
$ram = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
"Islemci: $cpu" | Out-File -Encoding ascii kanit\makine.txt
"Bilgisayar RAM (GB): $ram" | Out-File -Append -Encoding ascii kanit\makine.txt
docker info --format "Docker: {{.ServerVersion}} | Docker'a ayrilan CPU: {{.NCPU}} | Docker'a ayrilan bellek (bayt): {{.MemTotal}} | {{.OperatingSystem}} | cekirdek {{.KernelVersion}}" | Out-File -Append -Encoding ascii kanit\makine.txt
docker compose --profile arama --profile servis images | Out-File -Append -Encoding ascii kanit\makine.txt
Get-Content kanit\makine.txt

Baslik "4/7 Senaryo karti"
Araclar "python araclar/senaryo.py --grup $G --sablon $S > /kit/kanit/senaryo.txt; cat /kit/kanit/senaryo.txt"

Baslik "5/7 Kisa akis ornegi (10 sn, 5 olay/s) ve ilk 40 olay"
Araclar "python -u araclar/uretici.py --grup $G --sablon $S --hiz 5 --sure 10 2>&1 | tee /kit/kanit/ornek_uretim.log"
Araclar "python analiz/olay_ornegi.py --konu haberler --adet 40 --cikti kanit/ornek_olaylar.txt"

Baslik "6/7 Toplu veri: 3.000.000 haber, 14 gun -> s3://ham/haber/"
Araclar "(date -u +baslangic=%FT%TZ; python -u araclar/uretici.py --grup $G --sablon $S --toplu 3000000 --gun 14; date -u +bitis=%FT%TZ) 2>&1 | tee /kit/kanit/toplu_uretim.log"

Baslik "7/7 Kitin toplu is iskeleti bir kez (degistirmeden)"
Spark "spark-submit is/toplu_is.py --sablon $S 2>&1 | tee /kit/kanit/toplu_is_iskelet.log"

Baslik "BITTI - Claude'a 'adim1 bitti' yaz"
