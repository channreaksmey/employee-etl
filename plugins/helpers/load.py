"""
Load: Store processed employee data in MySQL
"""

import pandas as pd
from sqlalchemy import create_engine
from airflow.exceptions import AirflowFailException
import logging
import os

DB_CONFIG = {
    'host': os.getenv('MYSQL_HOST', 'mysql'),
    'port': int(os.getenv('MYSQL_PORT', 3306)),
    'user': os.getenv('MYSQL_USER', 'root'),
    'password': os.getenv('MYSQL_PASSWORD', 'rootpassword'),
    'database': os.getenv('MYSQL_DATABASE', 'employee_db')
}

logger = logging.getLogger(__name__)

def load_employees(**context):
    """
    Load employee data to MySQL
    """
    logger.info("=" * 60)
    logger.info("STEP 3: LOAD - Storing to MySQL")
    logger.info("=" * 60)
    
    # Pull from XCom
    ti = context['ti']
    clean_json = ti.xcom_pull(task_ids='transform_employees', key='clean_employees')
    
    if not clean_json:
        raise AirflowFailException("No data from transform task")
    
    df = pd.read_json(clean_json)
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce").dt.date
    df["execution_date"] = pd.to_datetime(df["execution_date"], errors="coerce").dt.date
    df["last_login_time"] = pd.to_datetime(df["last_login_time"], errors="coerce").dt.strftime("%H:%M:%S")
    logger.info(f"Loading {len(df)} records to MySQL")
    
    try:
        # Build connection string directly (bypass Airflow hook issues)
        # Update these with your actual credentials
        DB_CONFIG = {
            'host': 'mysql',  # or 'localhost' if MySQL on host
            'port': 3306,
            'user': 'root',
            'password': 'rootpassword',
            'database': 'employee_db'
        }
        
        conn_str = f"mysql+pymysql://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
        engine = create_engine(conn_str)
        
        logger.info(f"Connecting to MySQL at {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        
        # Create table
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS employees (
            id INT AUTO_INCREMENT PRIMARY KEY,
            first_name VARCHAR(100),
            gender VARCHAR(10),
            start_date DATE,
            last_login_time VARCHAR(20),
            salary DECIMAL(10,2),
            bonus_pct DECIMAL(5,3),
            senior_management BOOLEAN,
            team VARCHAR(100),
            final_salary DECIMAL(10,2),
            processed_at TIMESTAMP,
            execution_date DATE,
            INDEX idx_team (team),
            INDEX idx_salary (final_salary)
        )
        """
        
        with engine.connect() as conn:
            conn.execute(create_table_sql)
            logger.info("✅ Table 'employees' ready")
        
        # Load data
        df.to_sql(
            'employees',
            con=engine,
            if_exists='append',
            index=False,
            chunksize=1000
        )
        
        logger.info(f"Successfully loaded {len(df)} rows to MySQL")
        
        # Create summary view
        with engine.connect() as conn:
            conn.execute("""
                CREATE OR REPLACE VIEW employee_summary AS
                SELECT 
                    team,
                    COUNT(*) as employee_count,
                    AVG(salary) as avg_base_salary,
                    AVG(final_salary) as avg_final_salary,
                    SUM(final_salary) as total_payroll,
                    AVG(bonus_pct) as avg_bonus_pct
                FROM employees
                GROUP BY team
            """)
            logger.info("Summary view created")
        
        return f"Loaded {len(df)} employees to MySQL"
        
    except Exception as e:
        logger.error(f"Database load failed: {e}")
        raise AirflowFailException(f"MySQL load failed: {e}")