@echo off
rem Project Environment Activation Script (Windows CMD)
set "JAVA_HOME=E:\Java\jdk-17"
set "HADOOP_HOME=E:\hadoop"
set "PATH=E:\Java\jdk-17\bin;E:\hadoop\bin;E:\Big Data Project\venv\Scripts;%PATH%"
set "PIP_CACHE_DIR=E:\Big Data Project\data\temp\pip_cache"
set "SPARK_LOCAL_DIR=E:\Big Data Project\data\temp"

echo Configured JAVA_HOME=%JAVA_HOME%
echo Configured HADOOP_HOME=%HADOOP_HOME%
echo Configured PIP_CACHE_DIR=%PIP_CACHE_DIR%
echo Configured SPARK_LOCAL_DIR=%SPARK_LOCAL_DIR%

call "E:\Big Data Project\venv\Scripts\activate.bat"
