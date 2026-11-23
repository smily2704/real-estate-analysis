"""
Smoke test to verify PySpark functionality with a minimal DataFrame.
Does not load or process the 2GB dataset.
"""

import sys
import os
from pathlib import Path

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

def run_test():
    print("--- Starting Minimal Spark Verification Test ---")
    
    # Check Java Environment
    java_home = os.environ.get("JAVA_HOME")
    print(f"Active JAVA_HOME: {java_home}")
    
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
        print("PySpark module successfully imported.")
    except ImportError as e:
        print(f"[FAIL] PySpark is not installed in the active environment: {e}")
        return False
        
    try:
        temp_dir = str(PROJECT_ROOT / "data" / "temp")
        os.makedirs(temp_dir, exist_ok=True)
        
        print(f"Creating SparkSession with scratch dir on E: ({temp_dir})...")
        spark = SparkSession.builder \
            .appName("SmokeTest") \
            .master("local[2]") \
            .config("spark.driver.memory", "1g") \
            .config("spark.local.dir", temp_dir) \
            .config("spark.ui.enabled", "false") \
            .getOrCreate()
            
        print("SparkSession created successfully.")
        
        # Create tiny test data
        data = [
            ("Dallas", 3, 2, 350000.0),
            ("Austin", 4, 3, 550000.0),
            ("San Antonio", 3, 2, 275000.0),
            ("Houston", 5, 4, 620000.0),
            ("Plano", 4, 3, 480000.0)
        ]
        schema = StructType([
            StructField("city", StringType(), False),
            StructField("beds", IntegerType(), False),
            StructField("baths", IntegerType(), False),
            StructField("price", DoubleType(), False)
        ])
        
        df = spark.createDataFrame(data, schema)
        print("\nCreated Tiny DataFrame:")
        df.show()
        
        # Perform basic operation
        count = df.count()
        avg_price = df.agg({"price": "avg"}).collect()[0][0]
        print(f"Operation Results: Row Count = {count}, Average Price = ${avg_price:,.2f}")
        
        spark.stop()
        print("\n[SUCCESS] Minimal Spark test completed successfully.")
        return True
        
    except Exception as e:
        print(f"\n[FAIL] Spark execution encountered an error: {e}")
        return False

if __name__ == "__main__":
    success = run_test()
    sys.exit(0 if success else 1)
