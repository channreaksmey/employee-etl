# Employee Data Pipeline

Automated ETL pipeline for processing employee salary data with bonus calculations.

## Features

| Task | Implementation |
|------|---------------|
| Load CSV | `extract.py` reads GeeksforGeeks dataset |
| Clean Data | `transform.py` handles nulls, standardizes columns |
| Calculate final_salary | `salary + (salary * bonus% / 100)` |
| Store in MySQL | `load.py` with SQLAlchemy |
| Airflow DAG | `extract → transform → load` |
| Data Validation | No nulls in critical fields before load |
| Streamlit UI | Search, filter, visualize by team |

## Quick Start

```bash
# 1. Setup
echo "AIRFLOW_UID=$(id -u)" > .env

# 2. Start services
docker-compose up airflow-init  # Wait for completion
docker-compose up -d

# 3. Add MySQL connection in Airflow UI
# Admin → Connections → mysql_employee_db
# Host: mysql, Port: 3306, User: root, Password: rootpassword

# 4. Trigger DAG in Airflow UI

# 5. View dashboard
open http://localhost:8501
```

## Data Flow

```plain
employees.csv → Extract → Validate → Transform → Load → MySQL → Streamlit
                    ↓           ↓          ↓
                Read CSV    No nulls   Calculate
                            Check      final_salary
```

### Validation Rules

* No null values in `first_name`, `salary`, `bonus_%`
* Salary must be positive
* Bonus % between 0-100
