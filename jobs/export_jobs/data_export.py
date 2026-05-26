"""Data Export Job"""

import logging
import sys
from pyspark.sql import SparkSession
from src.utils.spark_utils import SparkHelper
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_data_export(source_path: str, output_path: str, format: str = "csv", environment: str = "dev"):
    """Execute data export job
    
    Args:
        source_path: Path to source data
        output_path: Path for exported data
        format: Export format (csv, parquet, delta)
        environment: Environment to run in (dev, staging, prod)
    """
    
    # Initialize
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("DataExport")
    
    logger.info(f"Starting Data Export job in {environment} environment")
    logger.info(f"Format: {format}")
    
    try:
        # Read source data
        logger.info(f"Reading data from {source_path}")
        
        if source_path.endswith('.parquet'):
            df = SparkHelper.read_parquet(spark, source_path)
        elif source_path.endswith('.csv'):
            df = SparkHelper.read_csv(spark, source_path)
        else:
            df = SparkHelper.read_delta(spark, source_path)
        
        logger.info(f"Source data row count: {df.count()}")
        
        # Export data based on format
        logger.info(f"Exporting data to {output_path} in {format} format")
        
        if format == "csv":
            SparkHelper.write_csv(df, output_path)
        elif format == "parquet":
            SparkHelper.write_parquet(df, output_path)
        elif format == "delta":
            SparkHelper.write_delta(df, output_path)
        else:
            raise ValueError(f"Unknown export format: {format}")
        
        logger.info("Data Export job completed successfully")
        return True
        
    except Exception as e:
        logger.error(f"Data Export job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    if len(sys.argv) < 3:
        logger.error("Usage: python data_export.py <source_path> <output_path> [format] [environment]")
        sys.exit(1)
    
    source_path = sys.argv[1]
    output_path = sys.argv[2]
    format = sys.argv[3] if len(sys.argv) > 3 else "csv"
    environment = sys.argv[4] if len(sys.argv) > 4 else "dev"
    
    success = run_data_export(source_path, output_path, format, environment)
    sys.exit(0 if success else 1)
