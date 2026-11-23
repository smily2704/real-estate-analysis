"""
Spark Ingestion Job:
Initializes optimized SparkSession and prepares raw dataset ingestion schema.
"""

from src.config.config import (
    RAW_DATA_PATH,
    PROCESSED_DATA_DIR,
    SPARK_APP_NAME,
    SPARK_MASTER,
    SPARK_DRIVER_MEMORY,
    SPARK_LOCAL_DIR,
    SPARK_SQL_SHUFFLE_PARTITIONS
)
from src.utils.logger import get_logger

logger = get_logger("SparkIngestion")

def get_spark_session():
    """
    Creates or retrieves an Apache Spark Session configured specifically
    to handle the 2GB / 12M records dataset on local hardware with low C: drive space.
    """
    try:
        from pyspark.sql import SparkSession
        logger.info("Initializing SparkSession...")
        spark = SparkSession.builder \
            .appName(SPARK_APP_NAME) \
            .master(SPARK_MASTER) \
            .config("spark.driver.memory", SPARK_DRIVER_MEMORY) \
            .config("spark.local.dir", SPARK_LOCAL_DIR) \
            .config("spark.sql.shuffle.partitions", SPARK_SQL_SHUFFLE_PARTITIONS) \
            .config("spark.default.parallelism", SPARK_SQL_SHUFFLE_PARTITIONS) \
            .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
            .getOrCreate()
        logger.info("SparkSession successfully created.")
        return spark
    except ImportError:
        logger.error("PySpark is not yet installed in the current environment.")
        raise
    except Exception as e:
        logger.error(f"Failed to create SparkSession: {e}")
        raise

if __name__ == "__main__":
    logger.info(f"Target raw dataset: {RAW_DATA_PATH}")
    logger.info(f"Target output directory: {PROCESSED_DATA_DIR}")
