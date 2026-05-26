"""Customer ETL Job"""

import logging
import sys
from pyspark.sql import SparkSession
from src.utils.spark_utils import SparkHelper
from src.utils.file_utils import FileHelper
from src.transformations.data_cleaner import DataCleaner
from src.transformations.validators import DataValidator
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_customer_etl(environment: str = "dev"):
    """Execute customer ETL job
    
    Args:
        environment: Environment to run in (dev, staging, prod)
    """
    
    # Initialize
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("CustomerETL")
    
    logger.info(f"Starting Customer ETL job in {environment} environment")
    
    try:
        # Read source data
        source_path = config.get_nested("jobs.customer_etl.source_path")
        logger.info(f"Reading customer data from {source_path}")
        df = SparkHelper.read_csv(spark, source_path)
        
        # Display initial stats
        logger.info(f"Initial row count: {df.count()}")
        
        # Data cleaning
        logger.info("Starting data cleaning...")
        df_cleaned = DataCleaner.remove_nulls(df)
        df_cleaned = DataCleaner.remove_duplicates(df_cleaned)
        df_cleaned = DataCleaner.trim_strings(df_cleaned)
        
        # Validate cleaned data
        logger.info("Validating cleaned data...")
        DataValidator.validate_nulls(df_cleaned)
        
        # Write output
        output_path = config.get_nested("jobs.customer_etl.output_path")
        logger.info(f"Writing cleaned customer data to {output_path}")
        SparkHelper.write_parquet(df_cleaned, output_path)
        
        logger.info(f"Customer ETL job completed successfully. Final row count: {df_cleaned.count()}")
        return True
        
    except Exception as e:
        logger.error(f"Customer ETL job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    success = run_customer_etl(environment)
    sys.exit(0 if success else 1)
