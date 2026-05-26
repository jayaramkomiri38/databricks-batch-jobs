"""Tests for Spark utilities"""

import pytest
from pyspark.sql import SparkSession
from src.utils.spark_utils import SparkHelper


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for testing"""
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()


class TestSparkHelper:
    """Tests for SparkHelper class"""
    
    def test_get_spark_session(self):
        """Test Spark session creation"""
        spark = SparkHelper.get_or_create_spark_session("test-app")
        assert spark is not None
        assert spark.sparkContext.appName == "test-app"
    
    def test_create_dataframe(self, spark):
        """Test DataFrame creation"""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        assert df.count() == 2
        assert len(df.columns) == 2
        assert set(df.columns) == {"id", "name"}
    
    def test_show_dataframe_info(self, spark):
        """Test DataFrame info display"""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        # This should not raise an exception
        SparkHelper.show_dataframe_info(df)
    
    def test_cache_dataframe(self, spark):
        """Test DataFrame caching"""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        cached_df = SparkHelper.cache_dataframe(df)
        assert cached_df is not None
        assert cached_df.count() == 2
