# Apache Airflow Learning Project

A comprehensive hands-on project exploring Apache Airflow 3.x concepts, from basic DAG creation to advanced scheduling and asset management.

## 📋 Table of Contents

- [Overview](#overview)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Installation](#setup--installation)
- [DAG Examples](#dag-examples)
  - [1. First DAG - Basics](#1-first-dag---basics)
  - [2. DAG Versioning](#2-dag-versioning)
  - [3. Operators](#3-operators)
  - [4. XCom (Cross-Communication)](#4-xcom-cross-communication)
  - [6. Parallel Tasks](#6-parallel-tasks)
  - [7. Scheduling with Presets](#7-scheduling-with-presets)
  - [8. Cron Scheduling](#8-cron-scheduling)
  - [9. Assets](#9-assets)
- [Key Concepts Learned](#key-concepts-learned)
- [Running the Project](#running-the-project)

---

## Overview

This project demonstrates various Apache Airflow features and best practices using **Airflow 3.x** with the new SDK-style DAG definitions. The project uses Docker Compose with CeleryExecutor, PostgreSQL, and Redis for a production-like local environment.

---

## Project Structure

```
Airflow/
├── config/
│   └── airflow.cfg          # Custom Airflow configuration
├── dags/
│   ├── 1_first_dag.py       # Basic DAG with task dependencies
│   ├── 2_dag_versioning.py  # DAG versioning example
│   ├── 3_operators.py       # Python & Bash operators
│   ├── 4_XCOM_auto.py       # XCom automatic data passing
│   ├── 6_parallel_tasks.py  # Parallel task execution (ETL)
│   ├── 7_scheduling_preset.py  # Preset scheduling (@daily)
│   ├── 8_cron_scheduling.py    # Cron expression scheduling
│   └── 9_assets.py          # Asset-based DAG triggering
├── logs/                    # Airflow task logs
├── plugins/                 # Custom plugins directory
├── docker-compose.yaml      # Docker Compose configuration
├── pyproject.toml           # Python project configuration
└── README.md
```

---

## Prerequisites

- **Docker** and **Docker Compose**
- **Python 3.12+** (for local development)
- **uv** (optional - for Python package management)

---

## Setup & Installation

### 1. Clone and Navigate
```bash
cd Airflow
```

### 2. Start Airflow Services
```bash
docker-compose up -d
```

### 3. Access Airflow UI
Open [http://localhost:8080](http://localhost:8080) in your browser.

**Default Credentials:**
- Username: `airflow`
- Password: `airflow`

---

## DAG Examples

### 1. First DAG - Basics
**File:** `dags/1_first_dag.py`

Demonstrates the fundamental structure of an Airflow DAG using the new SDK-style decorators.

**Key Concepts:**
- `@dag` decorator for DAG definition
- `@task.python` decorator for Python tasks
- Task dependencies using `>>` operator
- Sequential task execution: `first >> second >> third`

```python
@dag(dag_id="first_dag")
def first_dag():
    @task.python
    def first_task():
        print("This is the first task")
    # ...
    first >> second >> third
```

---

### 2. DAG Versioning
**File:** `dags/2_dag_versioning.py`

Shows how to version DAGs by adding new tasks while maintaining backward compatibility.

**Key Concepts:**
- Adding new tasks to existing DAGs
- Maintaining task history
- Version tracking through task additions

---

### 3. Operators
**File:** `dags/3_operators.py`

Explores different operator types in Airflow.

**Key Concepts:**
- **PythonOperator** via `@task.python` decorator
- **BashOperator** - Two ways to use:
  1. `@task.bash` decorator (modern approach)
  2. `BashOperator` class (traditional approach)

```python
# Method 1: Decorator
@task.bash
def run_after_loop():
    return "echo https://airflow.apache.org/"

# Method 2: Traditional
also_run_this = BashOperator(
    task_id="also_run_this",
    bash_command="echo https://airflow.apache.org/"
)
```

---

### 4. XCom (Cross-Communication)
**File:** `dags/4_XCOM_auto.py`

Demonstrates automatic XCom data passing between tasks using function arguments.

**Key Concepts:**
- Automatic XCom with return values
- Data passing via function parameters
- Implicit task dependencies from data flow
- No need for explicit `>>` when using XCom arguments

```python
@task.python
def first_task():
    return {"data": [1, 2, 3, 4, 5]}

@task.python
def second_task(data: dict):  # Automatically receives from first_task
    return {"trans_data": data["data"] * 2}

# Implicit dependency through arguments
first = first_task()
second = second_task(first)  # Airflow infers dependency
```

---

### 6. Parallel Tasks
**File:** `dags/6_parallel_tasks.py`

Implements a real-world ETL pipeline with parallel task execution.

**Key Concepts:**
- **Fan-out pattern**: One task to many parallel tasks
- **Fan-in pattern**: Many tasks to one task
- Manual XCom with `ti.xcom_push()` and `ti.xcom_pull()`
- Parallel execution using list notation: `[task1, task2, task3]`

```python
# ETL Pipeline Structure
extract >> [transform_api, transform_db, transform_s3] >> load
```

**Data Flow:**
```
                    ┌─ transform_task_api ─┐
                    │                      │
extract_task ──────►├─ transform_task_db  ─├──────► load_task
                    │                      │
                    └─ transform_task_s3  ─┘
```

---

### 7. Scheduling with Presets
**File:** `dags/7_scheduling_preset.py`

Uses Airflow's built-in scheduling presets.

**Key Concepts:**
- `start_date`: When DAG becomes eligible to run
- `schedule`: Preset schedules (`@once`, `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`)
- `is_paused_upon_creation`: Auto-enable DAG on creation
- Using `pendulum.datetime` for timezone-aware dates

```python
@dag(
    dag_id="first_scheduled_dag",
    start_date=datetime(year=2026, month=2, day=12, tz="UTC"),
    schedule="@daily",
    is_paused_upon_creation=False
)
```

**Available Presets:**
| Preset | Description |
|--------|-------------|
| `@once` | Run once |
| `@hourly` | Every hour |
| `@daily` | Every day at midnight |
| `@weekly` | Every Sunday at midnight |
| `@monthly` | First day of month at midnight |
| `@yearly` | First day of year at midnight |

---

### 8. Cron Scheduling
**File:** `dags/8_cron_scheduling.py`

Advanced scheduling using cron expressions and `CronTriggerTimetable`.

**Key Concepts:**
- Cron expression syntax: `minute hour day-of-month month day-of-week`
- `CronTriggerTimetable` for precise scheduling
- `end_date`: When DAG should stop running
- Timezone-aware scheduling

```python
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
    dag_id="first_scheduled_dag",
    start_date=datetime(year=2026, month=2, day=12, tz="UTC"),
    schedule=CronTriggerTimetable("0 16 * * MON-FRI", timezone="UTC"),
    end_date=datetime(year=2026, month=2, day=20, tz="UTC")
)
```

**Cron Expression Breakdown:**
```
0 16 * * MON-FRI
│ │  │ │ │
│ │  │ │ └── Day of week (Monday-Friday)
│ │  │ └──── Month (any)
│ │  └────── Day of month (any)
│ └───────── Hour (16:00 / 4 PM)
└─────────── Minute (0)
```

---

### 9. Assets
**File:** `dags/9_assets.py`

Introduces Airflow 3.x Assets for data-aware scheduling.

**Key Concepts:**
- `@asset` decorator for defining data assets
- URI-based asset identification
- Asset-triggered DAG runs
- File-based asset creation

```python
@asset(
    schedule="@daily",
    uri="/opt/airflow/logs/data/data_extract.txt",
    name="fetch_data"
)
def fetch_data(self):
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)
    with open(self.uri, 'w') as f:
        f.write("Data fetched successfully")
```

---

## Key Concepts Learned

| Concept | Description |
|---------|-------------|
| **DAG** | Directed Acyclic Graph - defines workflow |
| **Task** | Single unit of work in a DAG |
| **Operator** | Defines what a task does (Python, Bash, etc.) |
| **XCom** | Cross-communication between tasks |
| **Scheduling** | When and how often DAGs run |
| **Assets** | Data-aware scheduling triggers |
| **Dependencies** | Task execution order |
| **Parallel Execution** | Running multiple tasks simultaneously |

---

## Running the Project

### Start Services
```bash
docker-compose up -d
```

### View Logs
```bash
docker-compose logs -f airflow-webserver
```

### Stop Services
```bash
docker-compose down
```

### Reset Database (if needed)
```bash
docker-compose down -v  # Removes volumes
docker-compose up -d
```

---

## Tech Stack

- **Apache Airflow 3.1.6+**
- **PostgreSQL 16** - Metadata database
- **Redis** - Celery broker
- **CeleryExecutor** - Distributed task execution
- **Python 3.12+**

---

## Author

Ronit Ranjan Tripathy

---

## Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow 3.x Migration Guide](https://airflow.apache.org/docs/apache-airflow/stable/migrations/3-0-to-3-1.html)
- [Astronomer Guides](https://docs.astronomer.io/)
