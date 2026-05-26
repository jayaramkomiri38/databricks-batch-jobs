"""Sales Aggregation Job"""

import logging
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, count, avg, date_format
from src.utils.spark_utils import SparkHelper
from src.transformations.validators import DataValidator
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_sales_aggregation(environment: str = "dev"):
    """Execute sales aggregation job
    
    Args:
        environment: Environment to run in (dev, staging, prod)
    """
    
    # Initialize
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("SalesAggregation")
    
    logger.info(f"Starting Sales Aggregation job in {environment} environment")
    
    try:
        # Read source data
        source_path = config.get_nested("jobs.sales_aggregation.source_path")
        logger.info(f"Reading sales data from {source_path}")
        df = SparkHelper.read_parquet(spark, source_path)
        
        logger.info(f"Source data row count: {df.count()}")
        
        # Aggregation level
        agg_level = config.get_nested("jobs.sales_aggregation.aggregation_level", "daily")
        logger.info(f"Performing {agg_level} aggregation")
        
        # Aggregate data based on level
        if agg_level == "daily":
            df_agg = df.groupBy(
                date_format(col("sale_date"), "yyyy-MM-dd").alias("date")
            ).agg(
                spark_sum("amount").alias("total_sales"),
                count("*").alias("transaction_count"),
                avg("amount").alias("avg_transaction")
            ).orderBy("date")
        
        elif agg_level == "monthly":
            df_agg = df.groupBy(
                date_format(col("sale_date"), "yyyy-MM").alias("month")
            ).agg(
                spark_sum("amount").alias("total_sales"),
                count("*").alias("transaction_count"),
                avg("amount").alias("avg_transaction")
            ).orderBy("month")
        
        else:
            raise ValueError(f"Unknown aggregation level: {agg_level}")
        
        logger.info(f"Aggregated row count: {df_agg.count()}")
        
        # Validate aggregated data
        logger.info("Validating aggregated data...")
        DataValidator.validate_row_count(df_agg, min_rows=1)
        
        # Write output
        output_path = config.get_nested("jobs.sales_aggregation.output_path")
        logger.info(f"Writing aggregated sales data to {output_path}")
        SparkHelper.write_parquet(df_agg, output_path)
        
        logger.info("Sales Aggregation job completed successfully")
        return True
        
    except Exception as e:
        logger.error(f"Sales Aggregation job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    success = run_sales_aggregation(environment)
    sys.exit(0 if success else 1)
