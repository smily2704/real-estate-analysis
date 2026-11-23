# Project Environment Activation Script (PowerShell)
# Sets local runtime variables for Java 17, Hadoop Winutils, Spark scratch directory, and pip cache on E: drive

$env:JAVA_HOME = "E:\Java\jdk-17"
$env:HADOOP_HOME = "E:\hadoop"
$env:PATH = "E:\Java\jdk-17\bin;E:\hadoop\bin;E:\Big Data Project\venv\Scripts;" + $env:PATH
$env:PIP_CACHE_DIR = "E:\Big Data Project\data\temp\pip_cache"
$env:SPARK_LOCAL_DIR = "E:\Big Data Project\data\temp"

Write-Host "Configured JAVA_HOME = $env:JAVA_HOME" -ForegroundColor Cyan
Write-Host "Configured HADOOP_HOME = $env:HADOOP_HOME" -ForegroundColor Cyan
Write-Host "Configured PIP_CACHE_DIR = $env:PIP_CACHE_DIR" -ForegroundColor Cyan
Write-Host "Configured SPARK_LOCAL_DIR = $env:SPARK_LOCAL_DIR" -ForegroundColor Cyan

# Activate Python 3.12 virtual environment
& "E:\Big Data Project\venv\Scripts\Activate.ps1"
