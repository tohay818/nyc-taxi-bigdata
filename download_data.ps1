# 下载 NYC TLC 2023 全年 12 个月数据 + 区域字典（约 612 MB）
# 用法：右键本文件 → 使用 PowerShell 运行
$ErrorActionPreference = "Stop"
$dir = Join-Path $env:USERPROFILE "Downloads\bigdata"
$zoneDir = Join-Path $dir "zones"
New-Item -ItemType Directory -Force -Path $dir, $zoneDir | Out-Null

for ($m = 1; $m -le 12; $m++) {
    $mm = "{0:D2}" -f $m
    $out = Join-Path $dir "yellow_tripdata_2023-$mm.parquet"
    if (Test-Path $out) { Write-Host "跳过 $mm（已存在）"; continue }
    $url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-$mm.parquet"
    Write-Host "下载 $mm ..."
    curl.exe -L --retry 3 -o $out $url
}

$lookup = Join-Path $zoneDir "taxi_zone_lookup.csv"
if (-not (Test-Path $lookup)) {
    curl.exe -L -o $lookup "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
}
$zones = Join-Path $zoneDir "taxi_zones.zip"
if (-not (Test-Path $zones)) {
    curl.exe -L -o $zones "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
}

$total = (Get-ChildItem $dir -Filter *.parquet | Measure-Object Length -Sum).Sum / 1MB
Write-Host ("完成，数据在 {0}，共 {1:N1} MB" -f $dir, $total)
