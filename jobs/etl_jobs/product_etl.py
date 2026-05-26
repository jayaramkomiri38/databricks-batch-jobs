"""Product ETL Job"""

import logging
import sys
from pyspark.sql import SparkSession
from src.utils.spark_utils import SparkHelper
from src.transformations.data_cleaner import DataCleaner
from src.transformations.validators import DataValidator
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_product_etl(environment: str = "dev"):
    """Execute product ETL job
    
    Args:
        environment: Environment to run in (dev, staging, prod)
    """
    
    # Initialize
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("ProductETL")
    
    logger.info(f"Starting Product ETL job in {environment} environment")
    
    try:
        # Read source data
        source_path = config.get_nested("jobs.product_etl.source_path")
        logger.info(f"Reading product data from {source_path}")
        df = SparkHelper.read_csv(spark, source_path)
        
        logger.info(f"Initial row count: {df.count()}")
        
        # Data cleaning
        logger.info("Starting data cleaning...")
        df_cleaned = DataCleaner.remove_nulls(df)
        df_cleaned = DataCleaner.remove_duplicates(df_cleaned, ['product_id'])
        df_cleaned = DataCleaner.trim_strings(df_cleaned)
        df_cleaned = DataCleaner.standardize_case(df_cleaned, ['product_name'], 'lower')
        
        # Validate
        logger.info("Validating data...")
        DataValidator.validate_nulls(df_cleaned)
        DataValidator.validate_row_count(df_cleaned, min_rows=1)
        
        # Write output
        output_path = config.get_nested("jobs.product_etl.output_path")
        logger.info(f"Writing cleaned product data to {output_path}")
        SparkHelper.write_parquet(df_cleaned, output_path)
        
        logger.info(f"Product ETL job completed successfully. Final row count: {df_cleaned.count()}")
        return True
        
    except Exception as e:
        logger.error(f"Product ETL job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    success = run_product_etl(environment)
    sys.exit(0 if success else 1)
