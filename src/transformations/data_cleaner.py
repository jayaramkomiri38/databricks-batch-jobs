"""Data cleaning transformations"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, trim, lower, upper, regexp_replace, coalesce
)
import logging

logger = logging.getLogger(__name__)


class DataCleaner:
    """Class for data cleaning operations"""
    
    @staticmethod
    def remove_nulls(df: DataFrame, columns: list = None) -> DataFrame:
        """Remove rows with null values
        
        Args:
            df: Input DataFrame
            columns: Specific columns to check for nulls (None = all)
            
        Returns:
            DataFrame with nulls removed
        """
        logger.info(f"Removing null values from {columns or 'all columns'}")
        if columns:
            return df.dropna(subset=columns)
        return df.dropna()
    
    @staticmethod
    def remove_duplicates(df: DataFrame, columns: list = None) -> DataFrame:
        """Remove duplicate rows
        
        Args:
            df: Input DataFrame
            columns: Specific columns to check for duplicates (None = all)
            
        Returns:
            DataFrame with duplicates removed
        """
        logger.info(f"Removing duplicates from {columns or 'all columns'}")
        if columns:
            return df.drop_duplicates(subset=columns)
        return df.drop_duplicates()
    
    @staticmethod
    def trim_strings(df: DataFrame, columns: list = None) -> DataFrame:
        """Trim whitespace from string columns
        
        Args:
            df: Input DataFrame
            columns: Specific columns to trim (None = all string columns)
            
        Returns:
            DataFrame with trimmed strings
        """
        logger.info(f"Trimming whitespace from {columns or 'all string columns'}")
        
        if columns is None:
            # Trim all string columns
            string_cols = [c for c in df.columns if df.schema[c].dataType.typeName() == 'string']
            columns = string_cols
        
        for col_name in columns:
            df = df.withColumn(col_name, trim(col(col_name)))
        
        return df
    
    @staticmethod
    def standardize_case(df: DataFrame, columns: list, case: str = 'lower') -> DataFrame:
        """Standardize string case
        
        Args:
            df: Input DataFrame
            columns: Columns to standardize
            case: 'lower' or 'upper'
            
        Returns:
            DataFrame with standardized case
        """
        logger.info(f"Standardizing case to {case} for columns: {columns}")
        
        func = lower if case == 'lower' else upper
        for col_name in columns:
            df = df.withColumn(col_name, func(col(col_name)))
        
        return df
    
    @staticmethod
    def fill_nulls(df: DataFrame, fill_values: dict) -> DataFrame:
        """Fill null values with specified values
        
        Args:
            df: Input DataFrame
            fill_values: Dictionary mapping column names to fill values
            
        Returns:
            DataFrame with nulls filled
        """
        logger.info(f"Filling null values: {fill_values}")
        return df.fillna(fill_values)
    
    @staticmethod
    def remove_special_chars(df: DataFrame, columns: list, pattern: str = r'[^a-zA-Z0-9\s]') -> DataFrame:
        """Remove special characters from columns
        
        Args:
            df: Input DataFrame
            columns: Columns to clean
            pattern: Regex pattern of characters to remove
            
        Returns:
            DataFrame with special characters removed
        """
        logger.info(f"Removing special characters from: {columns}")
        
        for col_name in columns:
            df = df.withColumn(col_name, regexp_replace(col(col_name), pattern, ''))
        
        return df
