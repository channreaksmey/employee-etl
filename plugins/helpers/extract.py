"""
Extract: Load employee data from CSV
"""

import pandas as pd
from airflow.exceptions import AirflowFailException
import logging
import os

logger = logging.getLogger(__name__)

def extract_employees(**context):
    """
    Extract employee data from CSV file
    """
    logger.info("=" * 60)
    logger.info("STEP 1: EXTRACT - Loading Employee Data")
    logger.info("=" * 60)
    
    # File path
    file_path = '/opt/airflow/data/employees.csv'
    
    if not os.path.exists(file_path):
        raise AirflowFailException(f"File not found: {file_path}")
    
    try:
        # Read CSV with proper handling
        df = pd.read_csv(file_path)
        
        logger.info(f"Loaded {len(df)} rows from CSV")
        logger.info(f"Columns: {list(df.columns)}")
        
        # Show sample
        logger.info(f"\nSample data:\n{df.head(3).to_string()}")
        
        # Check for empty dataframe
        if df.empty:
            raise AirflowFailException("CSV file is empty")
        
        # Push to XCom
        context['ti'].xcom_push(key='raw_employees', value=df.to_json())
        context['ti'].xcom_push(key='row_count', value=len(df))
        
        return f"Extracted {len(df)} employee records"
        
    except Exception as e:
        logger.error(f"Extraction failed: {e}")
        raise AirflowFailException(f"Failed to extract data: {e}")