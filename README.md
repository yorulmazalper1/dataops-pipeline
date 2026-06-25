# DataOps Pipeline — dirty_store_transactions

End-to-end data pipeline: dirty CSV in object storage → cleaned with **PySpark** on a
**Spark client** → loaded into **PostgreSQL**, orchestrated by **Airflow 3.1.3**, deployed
via a **git-sync container** (CI) and run by **Airflow** (CD).

## Architecture (single docker-compose environment)

```
              GitHub repo (dev --PR--> main)
                        │
                        ▼  git-sync CONTAINER pulls "main" every 15s (CI, no manual copy)
                ┌────────────────────────┐
                │  dags-repo volume       │  /current/dags   +   /current/dataops_demo
                └───────┬─────────────────┘
            ┌───────────┴───────────────┐
            ▼                           ▼
   Airflow 3.1.3 (api-server,      spark_client (PySpark 3.5.3)
   scheduler, dag-processor,        reads the PySpark app from the
   triggerer) — LocalExecutor       same git-synced volume
            │  SSHOperator -> /opt/spark/bin/spark-submit
            ▼
   RustFS (s3a://dataops-bronze/raw/dirty_store_transactions.csv)
            │  clean (trim, strip $, drop dupes/nulls, parse date)
            ▼
   PostgreSQL  traindb.public.clean_data_transactions   (full load / overwrite)
```

## Services

| Service | Image | Purpose |
|---|---|---|
| postgres | postgres:13 | Airflow metadata DB **+** `traindb` (sink) |
| airflow-apiserver / scheduler / dag-processor / triggerer | apache/airflow:3.1.3 (built from `Dockerfile`) | Orchestration (LocalExecutor) |
| git-sync | git-sync:v4.4.0 | **Container** that pulls `main` into a shared volume (CI) |
| rustfs | rustfs/rustfs:latest | S3-compatible object storage (bronze) |
| spark_client | veribilimiokulu/pyspark:3.5.3 | Runs the PySpark cleaning app via SSH |

## Repo layout

```
dataops-pipeline/
├── docker-compose.yaml      # single environment
├── Dockerfile               # apache/airflow:3.1.3 + requirements.txt
├── requirements.txt         # airflow providers (ssh, postgres, amazon, common-io)
├── .env                     # UID, fernet key, RustFS keys, DAGS_REPO (git-sync)
├── dags/                    # Airflow DAGs  -> git-sync delivers these to Airflow
│   └── dataops_clean_dag.py
├── dataops_demo/            # PySpark apps -> git-sync delivers these to spark_client
│   └── clean_store_transactions.py
├── postgres/init/01_create_traindb.sql
└── data/dirty_store_transactions.csv   # the file we upload to RustFS
```

## How the assignment requirements are met

- **CI = git-sync container** — a dedicated `git-sync` service pulls the repo's `main`
  branch into a shared volume. Airflow DAGs *and* the PySpark app are read from that volume.
- **No manual copy** — the containers never read host files; the only path into the
  environment is commit → push → PR → merge to `main` → git-sync pull.
- **Merge to main → Airflow (CD)** — git-sync deploys the new code within ~15s; the DAG
  runs on its `@daily` schedule (and can be triggered manually).
- **Code runs on spark_client, not Airflow** — the DAG uses `SSHOperator` →
  `/opt/spark/bin/spark-submit`.
- **Reads from object storage** — Spark reads `s3a://dataops-bronze/...` from RustFS.
- **Sink** — full load into `traindb.public.clean_data_transactions` (`mode("overwrite")`).
- **dev/main + PR** — develop on `dev`, open a PR, review/approve, merge to `main`.

## Run

1. Set your repo URL in `.env` → `DAGS_REPO`.
2. `docker compose up --build -d`
3. RustFS console http://localhost:9001 (dataops / Ankara06) → create bucket
   `dataops-bronze`, upload the CSV as `raw/dirty_store_transactions.csv`.
4. Airflow UI http://localhost:8080 (airflow / airflow) → add connections:
   - `spark_ssh_conn` (SSH): host `spark_client`, user `ssh_train`, pass `Ankara06`, port 22
   - `traindb_conn` (Postgres): host `postgres`, schema `traindb`, user `airflow`, pass `airflow`, port 5432
5. Enable & trigger `dataops_clean_dag`.

## Credentials (local dev only)

| What | User | Password |
|---|---|---|
| Airflow UI | airflow | airflow |
| RustFS | dataops | Ankara06 |
| spark_client SSH | ssh_train | Ankara06 |
| PostgreSQL | airflow | airflow |
