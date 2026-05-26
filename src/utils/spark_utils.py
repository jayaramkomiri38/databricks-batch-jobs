"""Spark utilities and helper functions"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType
from typing import Optional, List, Any
import logging

logger = logging.getLogger(__name__)


class SparkHelper:
    """Helper class for Spark operations"""
    
    @staticmethod
    def get_or_create_spark_session(app_name: str, config: Optional[dict] = None) -> SparkSession:
        """Create or get Spark session
        
        Args:
            app_name: Name of the Spark application
            config: Optional dictionary of Spark configurations
            
        Returns:
            SparkSession instance
        """
        builder = SparkSession.builder.appName(app_name)
        
        if config:
            for key, value in config.items():
                builder = builder.config(key, value)
        
        return builder.getOrCreate()
    
    @staticmethod
    def read_parquet(spark: SparkSession, path: str) -> DataFrame:
        """Read parquet file
        
        Args:
            spark: SparkSession instance
            path: Path to parquet file
            
        Returns:
            DataFrame
        """
        logger.info(f"Reading parquet from {path}")
        return spark.read.parquet(path)
    
    @staticmethod
    def read_csv(spark: SparkSession, path: str, **options) -> DataFrame:
        """Read CSV file with options
        
        Args:
            spark: SparkSession instance
            path: Path to CSV file
            **options: Additional options for CSV reader
            
        Returns:
            DataFrame
        """
        logger.info(f"Reading CSV from {path}")
        return spark.read.csv(path, header=True, inferSchema=True, **options)
    
    @staticmethod
    def read_delta(spark: SparkSession, path: str) -> DataFrame:
        """Read Delta table
        
        Args:
            spark: SparkSession instance
            path: Path to Delta table
            
        Returns:
            DataFrame
        """
        logger.info(f"Reading Delta from {path}")
        return spark.read.format("delta").load(path)
    
    @staticmethod
    def write_parquet(df: DataFrame, path: str, mode: str = "overwrite") -> None:
        """Write DataFrame to parquet
        
        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode (overwrite, append, ignore, error)
        """
        logger.info(f"Writing parquet to {path} with mode {mode}")
        df.write.mode(mode).parquet(path)
    
    @staticmethod
    def write_delta(df: DataFrame, path: str, mode: str = "overwrite") -> None:
        """Write DataFrame to Delta format
        
        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode (overwrite, append, ignore, error)
        """
        logger.info(f"Writing Delta to {path} with mode {mode}")
        df.write.format("delta").mode(mode).save(path)
    
    @staticmethod
    def write_csv(df: DataFrame, path: str, mode: str = "overwrite", **options) -> None:
        """Write DataFrame to CSV
        
        Args:
            df: DataFrame to write
            path: Output path
            mode: Write mode (overwrite, append, ignore, error)
            **options: Additional CSV writer options
        """
        logger.info(f"Writing CSV to {path} with mode {mode}")
        df.write.mode(mode).csv(path, header=True, **options)
    
    @staticmethod
    def show_dataframe_info(df: DataFrame) -> None:
        """Display DataFrame schema and sample data
        
        Args:
            df: DataFrame to inspect
        """
        row_count = df.count()
        col_count = len(df.columns)
        logger.info(f"DataFrame shape: {row_count} rows, {col_count} columns")
        df.printSchema()
        df.show(5)
    
    @staticmethod
    def cache_dataframe(df: DataFrame) -> DataFrame:
        """Cache DataFrame in memory
        
        Args:
            df: DataFrame to cache
            
        Returns:
            Cached DataFrame
        """
        logger.info("Caching DataFrame")
        return df.cache()
    
    @staticmethod
    def repartition(df: DataFrame, partitions: int) -> DataFrame:
        """Repartition DataFrame
        
        Args:
            df: DataFrame to repartition
            partitions: Number of partitions
            
        Returns:
            Repartitioned DataFrame
        """
        logger.info(f"Repartitioning DataFrame to {partitions} partitions")
        return df.repartition(partitions)
