"""Data validation functions"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, count, lit
import logging
from typing import List, Dict

logger = logging.getLogger(__name__)


class DataValidator:
    """Class for data validation operations"""
    
    @staticmethod
    def validate_nulls(df: DataFrame, columns: List[str] = None) -> Dict[str, int]:
        """Check for null values in DataFrame
        
        Args:
            df: Input DataFrame
            columns: Specific columns to check (None = all)
            
        Returns:
            Dictionary with null counts per column
        """
        if columns is None:
            columns = df.columns
        
        null_counts = {}
        for col_name in columns:
            null_count = df.filter(col(col_name).isNull()).count()
            null_counts[col_name] = null_count
            logger.info(f"Column '{col_name}': {null_count} null values")
        
        return null_counts
    
    @staticmethod
    def validate_schema(df: DataFrame, expected_columns: List[str]) -> bool:
        """Validate DataFrame schema
        
        Args:
            df: Input DataFrame
            expected_columns: List of expected column names
            
        Returns:
            True if schema is valid, False otherwise
        """
        actual_columns = set(df.columns)
        expected_set = set(expected_columns)
        
        if actual_columns == expected_set:
            logger.info("Schema validation passed")
            return True
        else:
            missing = expected_set - actual_columns
            extra = actual_columns - expected_set
            
            if missing:
                logger.warning(f"Missing columns: {missing}")
            if extra:
                logger.warning(f"Extra columns: {extra}")
            
            return False
    
    @staticmethod
    def validate_row_count(df: DataFrame, min_rows: int = 0, max_rows: int = None) -> bool:
        """Validate DataFrame row count
        
        Args:
            df: Input DataFrame
            min_rows: Minimum expected rows
            max_rows: Maximum expected rows (None = unlimited)
            
        Returns:
            True if row count is valid, False otherwise
        """
        count = df.count()
        
        if count < min_rows:
            logger.error(f"Row count {count} is below minimum {min_rows}")
            return False
        
        if max_rows is not None and count > max_rows:
            logger.error(f"Row count {count} exceeds maximum {max_rows}")
            return False
        
        logger.info(f"Row count validation passed: {count} rows")
        return True
    
    @staticmethod
    def validate_data_types(df: DataFrame, expected_types: Dict[str, str]) -> bool:
        """Validate column data types
        
        Args:
            df: Input DataFrame
            expected_types: Dictionary mapping column names to expected types
            
        Returns:
            True if all data types match, False otherwise
        """
        schema_dict = {field.name: field.dataType.typeName() for field in df.schema.fields}
        
        is_valid = True
        for col_name, expected_type in expected_types.items():
            actual_type = schema_dict.get(col_name)
            if actual_type != expected_type:
                logger.error(f"Column '{col_name}': expected {expected_type}, got {actual_type}")
                is_valid = False
        
        if is_valid:
            logger.info("Data type validation passed")
        
        return is_valid
