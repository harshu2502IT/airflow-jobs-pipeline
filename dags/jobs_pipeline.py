import json
import os
import re
import sqlite3
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.sdk import dag, task

API_URL = "https://remotive.com/api/remote-jobs?category=data"
DATA_DIR = os.path.expanduser("~/airflow/data")
OUTPUT_DIR = os.path.expanduser("~/airflow/output")
DB_PATH = os.path.join(DATA_DIR, "jobs.db")

SKILLS = ["python", "sql", "spark", "airflow", "aws", "azure", "gcp",
          "power bi", "tableau", "pandas", "docker", "kafka", "dbt",
          "snowflake", "excel", "etl", "git"]


def notify_failure(context):
    """Runs when a task fails after all retries."""
    ti = context["task_instance"]
    print(f"ALERT: task '{ti.task_id}' in DAG '{ti.dag_id}' failed. "
          f"Error: {context.get('exception')}")


@dag(
    dag_id="jobs_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "on_failure_callback": notify_failure,
    },
    tags=["practice"],
)
def jobs_pipeline():

    @task
    def extract_jobs() -> str:
        os.makedirs(DATA_DIR, exist_ok=True)
        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()
        jobs = response.json()["jobs"]

        today = datetime.now().strftime("%Y-%m-%d")
        raw_path = os.path.join(DATA_DIR, f"raw_jobs_{today}.json")
        with open(raw_path, "w") as f:
            json.dump(jobs, f)

        print(f"Fetched {len(jobs)} jobs, saved to {raw_path}")
        return raw_path

    @task
    def clean_data(raw_path: str) -> str:
        df = pd.read_json(raw_path)
        print(f"Rows before cleaning: {len(df)}")

        df = df.drop_duplicates(subset="id")

        df = df[["id", "title", "company_name", "job_type",
                 "candidate_required_location", "publication_date",
                 "tags", "description"]].copy()
        df.columns = ["job_id", "title", "company", "job_type",
                      "location", "published_at", "tags", "description"]

        df["title"] = df["title"].str.strip().str.title()
        df["company"] = df["company"].str.strip()
        df["description"] = df["description"].apply(
            lambda x: re.sub(r"<[^>]+>", " ", str(x)).lower()
        )

        def find_skills(row):
            text = f"{row['title']} {' '.join(row['tags'])} {row['description']}".lower()
            found = [s for s in SKILLS if re.search(rf"\b{re.escape(s)}\b", text)]
            return ",".join(found)

        df["skills"] = df.apply(find_skills, axis=1)

        df = df.drop(columns=["description", "tags"])
        df["extracted_date"] = datetime.now().strftime("%Y-%m-%d")

        clean_path = raw_path.replace("raw_jobs_", "clean_jobs_").replace(".json", ".csv")
        df.to_csv(clean_path, index=False)

        print(f"Rows after cleaning: {len(df)}, saved to {clean_path}")
        return clean_path

    @task
    def load_to_db(clean_path: str) -> int:
        df = pd.read_csv(clean_path)
        df["skills"] = df["skills"].fillna("")
        df = df.astype(object).where(df.notna(), None)

        conn = sqlite3.connect(DB_PATH)
        try:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id         INTEGER PRIMARY KEY,
                    title          TEXT,
                    company        TEXT,
                    job_type       TEXT,
                    location       TEXT,
                    published_at   TEXT,
                    skills         TEXT,
                    extracted_date TEXT
                )
            """)
            rows = df[["job_id", "title", "company", "job_type", "location",
                       "published_at", "skills", "extracted_date"]].values.tolist()
            conn.executemany(
                "INSERT OR REPLACE INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.commit()
            total = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        finally:
            conn.close()

        print(f"Loaded {len(rows)} rows. Total rows in jobs table: {total}")
        return total

    @task
    def generate_report(total_rows: int) -> str:
        os.makedirs(OUTPUT_DIR, exist_ok=True)

        conn = sqlite3.connect(DB_PATH)
        try:
            df = pd.read_sql("SELECT job_id, skills FROM jobs WHERE skills != ''", conn)
        finally:
            conn.close()

        # one row per (job, skill), then count each skill
        skills = df["skills"].str.split(",").explode()
        top = skills.value_counts().head(10).reset_index()
        top.columns = ["skill", "job_count"]
        top["pct_of_jobs"] = (top["job_count"] / total_rows * 100).round(1)

        today = datetime.now().strftime("%Y-%m-%d")
        report_path = os.path.join(OUTPUT_DIR, f"top_skills_{today}.csv")
        top.to_csv(report_path, index=False)

        print("Top skills today:")
        print(top.to_string(index=False))
        print(f"Report saved to {report_path}")
        return report_path

    raw = extract_jobs()
    clean = clean_data(raw)
    total = load_to_db(clean)
    generate_report(total)


jobs_pipeline()
