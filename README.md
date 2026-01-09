# Airflow Data Engineering Project

##  Project Overview

This project demonstrates an end-to-end **Data Engineering pipeline using Apache Airflow**. It covers data ingestion, transformation, export, conditional workflows, failure handling, notifications, and automated testing. The project is designed to meet typical academic / assignment submission requirements and follows best practices used in real-world Airflow implementations.

---

##  Tech Stack

* **Apache Airflow 2.8.0** – Workflow orchestration
* **PostgreSQL** – Source and intermediate data storage
* **Docker & Docker Compose** – Containerized setup
* **Python 3.8** – DAGs, operators, tests
* **Pytest** – DAG validation and automated testing

---

##  Project Structure

```
airflow-data-engineering-project/
│
├── dags/                          # All Airflow DAGs
│   ├── dag1_csv_to_postgres.py
│   ├── dag2_data_transformation.py
│   ├── dag3_postgres_to_parquet.py
│   ├── dag4_conditional_workflow.py
│   └── dag5_notifications_failure_handling.py
│
├── plugins/                       # Custom Airflow plugins
│   └── operators/
│       └── csv_to_postgres_operator.py
│
├── data/                          # Input data
│   └── input.csv
│
├── output/                        # Generated outputs (Parquet files)
│
├── tests/                         # Automated test cases
│   ├── test_dag1.py
│   ├── test_dag2.py
│   └── test_utils.py
│
├── docker-compose.yml             # Docker services configuration
└── README.md                      # Project documentation
```

---

##  DAG Descriptions

### **DAG 1 – CSV to PostgreSQL Ingestion**

* Creates PostgreSQL table
* Truncates existing data
* Loads CSV data into PostgreSQL
* Ensures correct task dependencies and no cycles

### **DAG 2 – Data Transformation**

* Reads raw data from PostgreSQL
* Performs basic transformations
* Stores transformed results back to PostgreSQL

### **DAG 3 – PostgreSQL to Parquet Export**

* Validates table existence
* Exports transformed data to Parquet format
* Performs post-export validation

### **DAG 4 – Conditional Workflow**

* Uses branching logic
* Executes tasks conditionally based on data checks

### **DAG 5 – Notifications & Failure Handling**

* Simulates task failure intentionally
* Logs failure details
* Triggers failure callback and alert mechanism
* Demonstrates retry and failure handling logic

---

##  Plugins

* Custom **Operator** implemented under `plugins/operators`
* No custom hooks were required as Airflow provider hooks were sufficient
* Follows Airflow plugin best practices

---

##  Testing

Automated tests are written using **pytest** to validate:

* DAG loading without errors
* Task IDs and task counts
* Task dependencies
* Schedule intervals
* Absence of cyclic dependencies

### Run Tests

```bash
docker-compose exec airflow-webserver python -m pytest tests/ -v
```

✅ All tests pass successfully.

---

##  How to Run the Project

1. **Start Docker containers**

```bash
docker-compose up -d
```

2. **Access Airflow UI**

* URL: [http://localhost:8080](http://localhost:8080)
* Username: `airflow`
* Password: `airflow`

3. **Trigger DAGs in order**

* DAG 1 → DAG 2 → DAG 3 → DAG 4 → DAG 5

---

##  Submission Checklist

* [x] All DAGs implemented
* [x] Task dependencies correctly defined
* [x] Custom plugin implemented
* [x] Failure handling and notifications included
* [x] Automated tests written and passing
* [x] Dockerized environment
* [x] README documentation provided

---

##  Key Learnings

* Airflow DAG design and best practices
* Custom operators and plugins
* Failure handling and callbacks
* DAG testing using pytest
* Docker-based Airflow setup

---

## ✅ Final Status

**Project successfully completed and ready for submission.**
