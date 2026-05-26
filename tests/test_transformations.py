"""Tests for data transformations"""

import pytest
from pyspark.sql import SparkSession
from src.transformations.data_cleaner import DataCleaner
from src.transformations.validators import DataValidator


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for testing"""
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()


class TestDataCleaner:
    """Tests for DataCleaner class"""
    
    def test_remove_nulls(self, spark):
        """Test null removal"""
        data = [(1, "Alice"), (2, None), (3, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        cleaned = DataCleaner.remove_nulls(df)
        assert cleaned.count() == 2
    
    def test_remove_duplicates(self, spark):
        """Test duplicate removal"""
        data = [(1, "Alice"), (1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        cleaned = DataCleaner.remove_duplicates(df)
        assert cleaned.count() == 2
    
    def test_trim_strings(self, spark):
        """Test string trimming"""
        data = [(1, "  Alice  "), (2, " Bob ")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        cleaned = DataCleaner.trim_strings(df, ["name"])
        result = cleaned.collect()
        
        assert result[0]["name"] == "Alice"
        assert result[1]["name"] == "Bob"


class TestDataValidator:
    """Tests for DataValidator class"""
    
    def test_validate_nulls(self, spark):
        """Test null validation"""
        data = [(1, "Alice"), (2, None), (3, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        null_counts = DataValidator.validate_nulls(df, ["name"])
        assert null_counts["name"] == 1
    
    def test_validate_schema(self, spark):
        """Test schema validation"""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        assert DataValidator.validate_schema(df, ["id", "name"]) is True
        assert DataValidator.validate_schema(df, ["id", "name", "age"]) is False
    
    def test_validate_row_count(self, spark):
        """Test row count validation"""
        data = [(1, "Alice"), (2, "Bob"), (3, "Charlie")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        assert DataValidator.validate_row_count(df, min_rows=1, max_rows=5) is True
        assert DataValidator.validate_row_count(df, min_rows=5) is False
