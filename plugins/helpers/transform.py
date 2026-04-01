"""
Transform: Clean data, calculate final_salary, validate
"""

import pandas as pd
import numpy as np
from airflow.exceptions import AirflowFailException
import logging

logger = logging.getLogger(__name__)

def transform_employees(**context):
    """
    Clean employee data and calculate final_salary
    """
    logger.info("=" * 60)
    logger.info("STEP 2: TRANSFORM - Cleaning & Calculating")
    logger.info("=" * 60)
    
    # Pull from XCom
    ti = context['ti']
    raw_json = ti.xcom_pull(task_ids='extract_employees', key='raw_employees')
    
    if not raw_json:
        raise AirflowFailException("No data from extract task")
    
    df = pd.read_json(raw_json)
    initial_count = len(df)
    logger.info(f"Received {initial_count} rows")
    
    # Standardize column names (handle spaces)
    df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")
    df = df.rename(columns={"bonus_%": "bonus_pct"})
    logger.info(f"Standardized columns: {list(df.columns)}")
    
    # ============================================================
    # PRE-CLEANING: Remove rows with null first_name
    # ============================================================
    
    logger.info("-" * 60)
    logger.info("PRE-CLEANING")
    logger.info("-" * 60)
    logger.info(f"Columns after normalization: {list(df.columns)}")
    
    # Remove rows with null first_name (can't identify employee)
    df_clean = df.dropna(subset=['first_name']).copy()
    removed = initial_count - len(df_clean)
    logger.info(f"Removed {removed} rows with null first_name")
    logger.info(f"Remaining: {len(df_clean)} rows")
    
    # ============================================================
    # DATA VALIDATION
    # ============================================================
    
    logger.info("-" * 60)
    logger.info("DATA VALIDATION")
    logger.info("-" * 60)
    
    # Check critical fields (after removing null first_names)
    critical_fields = ['first_name', 'salary', 'bonus_pct']
    validation_errors = []
    
    for field in critical_fields:
        if field not in df_clean.columns:
            validation_errors.append(f"Missing required column: {field}")
            continue
            
        null_count = df_clean[field].isnull().sum()
        if null_count > 0:
            validation_errors.append(f"{field} has {null_count} null values")
        else:
            logger.info(f"{field}: No null values")
    
    # Check salary is positive
    if 'salary' in df_clean.columns:
        negative_salaries = (df_clean['salary'] < 0).sum()
        if negative_salaries > 0:
            validation_errors.append(f"{negative_salaries} records have negative salary")
        else:
            logger.info("Salary: All positive values")
    
    # Check bonus % range
    if 'bonus_pct' in df_clean.columns:
        invalid_bonus = ((df_clean['bonus_pct'] < 0) | (df_clean['bonus_pct'] > 100)).sum()
        if invalid_bonus > 0:
            validation_errors.append(f"{invalid_bonus} records have invalid bonus %")
        else:
            logger.info("Bonus %: All within valid range")
    
    # Fail if validation errors
    if validation_errors:
        error_msg = "VALIDATION FAILED:\n" + "\n".join(f"  - {e}" for e in validation_errors)
        logger.error(error_msg)
        raise AirflowFailException(error_msg)
    
    logger.info("All validation checks passed!")
    
    # ============================================================
    # DATA CLEANING
    # ============================================================
    
    logger.info("-" * 60)
    logger.info("DATA CLEANING")
    logger.info("-" * 60)
    
    # Fill missing teams with 'Unassigned'
    df_clean['team'] = df_clean['team'].fillna('Unassigned')
    
    # Fill missing senior_management with False
    df_clean['senior_management'] = df_clean['senior_management'].fillna(False)
    
    # Convert data types
    df_clean['salary'] = pd.to_numeric(df_clean['salary'], errors='coerce')
    df_clean['bonus_pct'] = pd.to_numeric(df_clean['bonus_pct'], errors='coerce')
    df_clean['start_date'] = pd.to_datetime(df_clean['start_date'], errors='coerce')
    
    # Standardize text fields
    text_fields = ['first_name', 'gender', 'team']
    for field in text_fields:
        if field in df_clean.columns:
            df_clean[field] = df_clean[field].astype(str).str.strip().str.title()
    
    # Convert senior_management to boolean
    df_clean['senior_management'] = df_clean['senior_management'].map({
        True: True, 'True': True, 'true': True,
        False: False, 'False': False, 'false': False
    }).fillna(False)
    
    logger.info(f"Cleaned data: {len(df_clean)} rows")
    
    # ============================================================
    # CALCULATE FINAL SALARY
    # ============================================================
    
    logger.info("-" * 60)
    logger.info("CALCULATING FINAL SALARY")
    logger.info("-" * 60)
    
    # Formula: final_salary = salary + (salary * bonus_percentage / 100)
    df_clean['final_salary'] = df_clean['salary'] + (
        df_clean['salary'] * df_clean['bonus_pct'] / 100
    )
    df_clean['final_salary'] = df_clean['final_salary'].round(2)
    
    logger.info(f"Formula: final_salary = salary + (salary * bonus_pct / 100)")
    
    # Show sample
    sample = df_clean[['first_name', 'salary', 'bonus_pct', 'final_salary']].head(3)
    logger.info(f"\nSample calculations:\n{sample.to_string()}")
    
    # Add metadata
    df_clean['processed_at'] = pd.Timestamp.now()
    df_clean['execution_date'] = context['ds']
    
    # Summary
    logger.info("-" * 60)
    logger.info("SUMMARY")
    logger.info("-" * 60)
    logger.info(f"Total employees: {len(df_clean)}")
    logger.info(f"Avg base salary: ${df_clean['salary'].mean():,.2f}")
    logger.info(f"Avg final salary: ${df_clean['final_salary'].mean():,.2f}")
    logger.info(f"Total payroll: ${df_clean['final_salary'].sum():,.2f}")
    
    # Push to XCom
    ti.xcom_push(key="clean_employees", value=df_clean.to_json(date_format="iso"))
    ti.xcom_push(key='processed_count', value=len(df_clean))
    
    return f"Transformed {len(df_clean)} records with final_salary calculated"