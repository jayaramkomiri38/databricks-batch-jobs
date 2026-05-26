"""File utilities and helper functions"""

import os
import shutil
from pathlib import Path
from typing import List
import logging

logger = logging.getLogger(__name__)


class FileHelper:
    """Helper class for file operations"""
    
    @staticmethod
    def create_directory(path: str) -> None:
        """Create directory if it doesn't exist
        
        Args:
            path: Directory path
        """
        Path(path).mkdir(parents=True, exist_ok=True)
        logger.info(f"Directory created/verified: {path}")
    
    @staticmethod
    def file_exists(path: str) -> bool:
        """Check if file exists
        
        Args:
            path: File path
            
        Returns:
            True if file exists, False otherwise
        """
        return Path(path).exists()
    
    @staticmethod
    def delete_file(path: str) -> None:
        """Delete file
        
        Args:
            path: File path
        """
        if Path(path).exists():
            Path(path).unlink()
            logger.info(f"File deleted: {path}")
    
    @staticmethod
    def delete_directory(path: str) -> None:
        """Delete directory and all contents
        
        Args:
            path: Directory path
        """
        if Path(path).exists():
            shutil.rmtree(path)
            logger.info(f"Directory deleted: {path}")
    
    @staticmethod
    def list_files(directory: str, extension: str = None) -> List[str]:
        """List files in directory
        
        Args:
            directory: Directory path
            extension: Optional file extension filter (e.g., '.csv')
            
        Returns:
            List of file paths
        """
        path = Path(directory)
        if extension:
            files = list(path.glob(f"*{extension}"))
        else:
            files = list(path.glob("*"))
        
        return [str(f) for f in files if f.is_file()]
