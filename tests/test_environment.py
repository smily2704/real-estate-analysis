"""
Diagnostic test script to verify local hardware resources, environment, and dataset presence.
"""

import sys
import os
import shutil
import psutil
from pathlib import Path

def test_dataset():
    data_path = Path(__file__).resolve().parent.parent / "realestatedataset-texas-2026-09.csv"
    assert data_path.exists(), f"Dataset not found at {data_path}"
    size_bytes = data_path.stat().st_size
    assert size_bytes > 0, "Dataset file is empty"
    print(f"[OK] Dataset located: {data_path.name} ({size_bytes / (1024**3):.2f} GB)")

def test_system_resources():
    vm = psutil.virtual_memory()
    total_ram_gb = vm.total / (1024**3)
    available_ram_gb = vm.available / (1024**3)
    
    e_free_gb = shutil.disk_usage("E:\\").free / (1024**3)
    c_free_gb = shutil.disk_usage("C:\\").free / (1024**3)
    
    print(f"[INFO] Total RAM: {total_ram_gb:.2f} GB, Available RAM: {available_ram_gb:.2f} GB")
    print(f"[INFO] Free disk space - E: Drive (Workspace): {e_free_gb:.2f} GB, C: Drive (System): {c_free_gb:.2f} GB")
    
    if available_ram_gb < 2.0:
        print("[WARNING] Low available RAM (< 2.0 GB). Close memory-heavy applications before launching Spark.")
    if c_free_gb < 2.0:
        print("[WARNING] Low C: drive space (< 2.0 GB). Temp and spill directories must be redirected to E: drive.")

def test_environment_status():
    print(f"[INFO] Python Version: {sys.version.split()[0]} ({sys.executable})")
    
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        print(f"[INFO] JAVA_HOME: {java_home}")
    else:
        print("[WARNING] JAVA_HOME is not set in environment variables.")

if __name__ == "__main__":
    print("--- Running Environment Diagnostics ---")
    test_dataset()
    test_system_resources()
    test_environment_status()
    print("--- Diagnostics Completed ---")
