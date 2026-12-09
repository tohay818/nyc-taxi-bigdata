# 下载搭建集群需要的 3 个安装包（Hadoop 3.3.6 / Spark 3.5.10 / JDK 11，约 1.3 GB）
# 用法：右键本文件 → 使用 PowerShell 运行；下载完成后与 Dockerfile 放在同一目录再 docker build
$ErrorActionPreference = "Stop"
$dir = Join-Path (Split-Path -Parent $MyInvocation.MyCommand.Path) "deploy"

$items = @(
    @{ url = "https://mirrors.tuna.tsinghua.edu.cn/apache/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz"; out = "hadoop.tar.gz" },
    @{ url = "https://mirrors.tuna.tsinghua.edu.cn/apache/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz"; out = "spark.tgz" },
    @{ url = "https://mirrors.tuna.tsinghua.edu.cn/Adoptium/11/jdk/x64/linux/OpenJDK11U-jdk_x64_linux_hotspot_11.0.33.1_1.tar.gz"; out = "openjdk11.tar.gz" }
)

foreach ($it in $items) {
    $out = Join-Path $dir $it.out
    if (Test-Path $out) { Write-Host "跳过 $($it.out)（已存在）"; continue }
    Write-Host "下载 $($it.out) ..."
    curl.exe -L --retry 3 -o $out $it.url
}
Write-Host "完成。现在在 $dir 下执行：docker build -t bd-node:1.0 ."
