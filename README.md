# Daily Jobs ETL Pipeline (Apache Airflow)
 
A small data engineering project that uses **Apache Airflow** to run a daily ETL pipeline: it pulls data-job listings from a public API, cleans them with Pandas, stores them in a database, and generates a "top skills" report.
 
Built to practice core Airflow concepts hands-on, running on **WSL (Ubuntu) without Docker**.
 
---
 
## Pipeline overview
 
```
extract_jobs  →  clean_data  →  load_to_db  →  generate_report
```
 
| Task | What it does |
|---|---|
| `extract_jobs` | Calls the [Remotive API](https://remotive.com/api/remote-jobs?category=data) and saves the raw JSON to `~/airflow/data/` |
| `clean_data` | Pandas: removes duplicates, renames columns, normalizes text, strips HTML, extracts skills (Python, SQL, Spark, ...) and saves a clean CSV |
| `load_to_db` | Loads the CSV into a SQLite table (`jobs`) using `INSERT OR REPLACE` on `job_id`, so re-runs do not create duplicates (idempotent) |
| `generate_report` | SQL/Pandas: counts the top 10 skills and saves `top_skills_<date>.csv` to `~/airflow/output/` |
 
Tasks pass **file paths** between each other (not large dataframes), which keeps XComs small.
 
---
 
## Airflow concepts practiced
 
- `@dag` and `@task` decorators (Airflow 3 `airflow.sdk`)
- Scheduling with `@daily` and `catchup=False`
- Task dependencies and passing data via return values (XCom)
- `retries` and `retry_delay`
- `on_failure_callback` for failure alerts
- Idempotent loads
- Testing with `airflow dags test` and reading task logs in the UI
---
 
## Tech stack
 
- Python 3.12
- Apache Airflow 3.x (`airflow standalone`)
- Pandas, Requests
- SQLite
- WSL2 (Ubuntu), no Docker
---
 
## Project structure
 
```
airflow-jobs-pipeline/
├── dags/
│   └── jobs_pipeline.py     # the DAG
├── requirements.txt
├── .gitignore
└── README.md
```
 
At runtime the pipeline creates (these are **not** committed to Git):
 
```
~/airflow/data/      raw_jobs_<date>.json, clean_jobs_<date>.csv, jobs.db
~/airflow/output/    top_skills_<date>.csv
```
 
---
 
## Setup and run
 
### 1. Create a virtual environment and install Airflow
```bash
mkdir -p ~/airflow-project && cd ~/airflow-project
python3 -m venv venv
source venv/bin/activate
export AIRFLOW_HOME=~/airflow
 
AIRFLOW_VERSION=3.0.6   # use the version you installed
PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
 
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
pip install -r requirements.txt
```
 
### 2. Copy the DAG into Airflow's dags folder
```bash
mkdir -p ~/airflow/dags
cp dags/jobs_pipeline.py ~/airflow/dags/
```
 
### 3. Test the pipeline from the command line
```bash
airflow dags test jobs_pipeline
```
 
### 4. Run it with the UI
```bash
airflow standalone
```
Open http://localhost:8080, log in (the password is printed in the terminal), un-pause `jobs_pipeline`, and trigger a run.
 
### 5. Check the results
```bash
ls ~/airflow/data ~/airflow/output
cat ~/airflow/output/top_skills_*.csv
sqlite3 ~/airflow/data/jobs.db "SELECT title, company, skills FROM jobs LIMIT 5;"
```
 
---
 
## Example report output
 
<!-- Replace this with your real output from top_skills_<date>.csv -->
 
| skill | job_count | pct_of_jobs |
|---|---|---|
| ... | ... | ... |
 
---
 
## What I have done so far
 
- [x] Installed and ran Airflow on WSL without Docker
- [x] Built the 4-task ETL DAG (extract, clean, load, report)
- [x] Cleaned and enriched the data with Pandas (dedupe, text cleanup, skill extraction)
- [x] Loaded data into SQLite with an idempotent upsert
- [x] Generated a top-10 skills report
- [x] Added retries, retry delay and a failure callback
- [x] Tested failure handling by breaking the API URL on purpose
---
 
## What I am doing next
 
- [ ] **Branching:** skip the load and report tasks when the API returns zero rows (`@task.branch`)
- [ ] **TaskGroup:** group the cleaning steps so the UI graph is easier to read
- [ ] **PostgreSQL + LocalExecutor:** replace SQLite with PostgreSQL and run tasks in parallel
- [ ] **Dashboard:** connect the database to a Power BI or Streamlit dashboard for the skills trend
- [ ] **Polish:** add a pipeline diagram and UI screenshots to this README
---
 
## Author
 
**Harshwardhan** — building a career in data analytics and data engineering.
 
