# MLOps Lab — Full Stack with Dagster + MLflow

**Level 2 — Everything from Level 1 plus pipeline automation and experiment tracking.**

Builds on Level 1 (DVC + lakeFS) by adding Dagster for orchestration and MLflow for experiment tracking.

## Author

**Vivek** — School of Core AI

---

## What You Will Learn (Additional from Level 1)

- How Dagster automates the pipeline with schedules and sensors
- How quality gates prevent publishing bad models (accuracy ≥ 0.80)
- How lakeFS sync happens automatically after each pipeline run
- How MLflow logs parameters, metrics, and model artifacts
- How all four web interfaces work together (Dagster, lakeFS, MLflow, MinIO)
- How to trigger pipeline runs manually, by schedule, or by parameter changes

## Architecture (Level 2)

```
GitHub          Source code, Git commits, Git tags
DVC             Data versioning, hashing, pipeline dependencies
lakeFS          Dataset browser UI, version tags, CSV preview, DuckDB
MinIO           S3-compatible physical storage (shared by DVC + lakeFS + MLflow)
Dagster         Job execution, scheduling, sensors, quality gates
MLflow          Experiment tracking, parameters, metrics, model artifacts
```

### Service Ports

| Service   | Port  | URL                       | Purpose                          |
|-----------|-------|---------------------------|----------------------------------|
| lakeFS    | 8000  | http://localhost:8000     | Dataset versions, CSV preview    |
| MLflow    | 5000  | http://localhost:5000     | Experiment runs, metrics         |
| Dagster   | 3000  | http://localhost:3000     | Pipeline execution, schedules    |
| MinIO API | 9000  | http://localhost:9000     | S3-compatible storage API        |
| MinIO UI  | 9001  | http://localhost:9001     | Storage browser                  |

---

## Prerequisites

- Python 3.10+
- Git
- Docker Desktop
- Complete Level 1 first (understand DVC + lakeFS basics)

---

## Step-by-Step Setup

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Configure Environment

```bash
copy .env.example .env
```

Edit `.env` — enable Dagster and MLflow:

```env
PROJECT_NAME=proj-1
STORAGE_BACKEND=minio
DVC_REMOTE=minio
GIT_PUSH_ENABLED=false
LAKEFS_SYNC_ENABLED=true
MLFLOW_ENABLED=true
MLFLOW_TRACKING_URI=http://localhost:5000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET=mlops-storage
LAKECTL_SERVER_ENDPOINT_URL=http://localhost:8000
LAKECTL_CREDENTIALS_ACCESS_KEY_ID=AKIAIOSFOLKFSSAMPLES
LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
LAKEFS_REPOSITORY=proj-1
```

### Step 3: Start Full Docker Stack

```bash
docker compose -f docker/compose.full.yml --env-file .env up -d
docker compose -f docker/compose.full.yml ps
```

Wait for all services to show `healthy`:
- `mlops-minio` — S3-compatible storage
- `mlops-lakefs-db` — lakeFS metadata database
- `mlops-lakefs` — lakeFS web UI (port 8000)
- `mlops-mlflow-db` — MLflow metadata database
- `mlops-mlflow` — MLflow web UI (port 5000)

### Step 4: Create lakeFS Admin (first time only)

```bash
docker exec mlops-lakefs lakefs superuser -c /home/lakefs/.lakefs.yaml --user-name admin --access-key-id AKIAIOSFOLKFSSAMPLES --secret-access-key "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
```

### Step 5: Configure Storage and Initialize lakeFS

```bash
python scripts/configure_storage.py --backend minio
python scripts/init_project.py --project proj-1
```

### Step 6: Run the DVC Pipeline Manually (first time)

```bash
dvc repro
dvc push -r minio
dvc metrics show
```

### Step 7: Sync to lakeFS Manually (first time)

```bash
python scripts/sync_version.py --tag v1
```

### Step 8: Start Dagster

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

Open http://localhost:3000 in your browser.

### Step 9: Understand the Dagster Pipeline

The `dvc_pipeline_job` contains 8 assets that run in order:

```
dvc_pipeline_run        → Run DVC pipeline (dvc repro)
       ↓
dvc_push_data           → Push artifacts to MinIO (dvc push)
       ↓
pipeline_metrics        → Read accuracy, f1, roc_auc
pipeline_data_metrics   → Read row counts, feature stats
pipeline_params         → Read params.yaml
       ↓
git_version_push        → Git commit + tag (auto-incremented)
       ↓
lakefs_sync             → Import DVC data to lakeFS + create tag
       ↓
mlflow_log_run          → Log params, metrics, artifacts to MLflow
```

**Quality gate:** The `check_accuracy` asset check verifies accuracy ≥ 0.80.

**Concurrency lock:** Prevents simultaneous pipeline runs from corrupting the working tree.

### Step 10: Run the Pipeline via Dagster UI

1. Open http://localhost:3000
2. Go to **Overview** → find `dvc_pipeline_job`
3. Click **Launch Run**
4. Watch the run progress — each asset executes in sequence
5. When complete, check the run status (should be **Success**)

The pipeline automatically:
1. Runs `dvc repro`
2. Pushes data to MinIO
3. Validates accuracy ≥ 0.80
4. Creates Git commit + version tag (v2, v3, ...)
5. Syncs to lakeFS (creates matching tag)
6. Logs to MLflow

### Step 11: View Results in All UIs

| UI | URL | What to check |
|----|-----|---------------|
| Dagster | http://localhost:3000 | Run status, timing, asset lineage |
| lakeFS | http://localhost:8000 | New version tag with dataset files |
| MLflow | http://localhost:5000 | Experiment run with metrics and artifacts |
| MinIO | http://localhost:9001 | Physical DVC hash objects |
| GitHub | your-repo-url | New commit + tag (if push enabled) |

### Step 12: Scheduled Execution

The `every_10_minutes` schedule runs the pipeline automatically:

- **Cron:** `*/2 * * * *` (every 2 minutes — preserved from original)
- **Timezone:** `Asia/Kolkata`
- No manual action needed — it triggers on its own

Check the **Automation** tab in Dagster UI to see the schedule status.

### Step 13: Sensor-Triggered Execution

The `params_change_sensor` watches `params.yaml`. When parameters change, it auto-triggers a run.

```bash
# Edit params.yaml — change n_samples from 800 to 1000
notepad params.yaml
```

Within 30 seconds, the sensor detects the change and launches a new run. Check the Dagster UI to see it.

### Step 14: Enable Auto Git Push (Optional)

In `.env`:

```env
GIT_PUSH_ENABLED=true
GITHUB_REPO_URL=https://github.com/youruser/yourrepo.git
GITHUB_TOKEN=ghp_yourtokenhere
```

Now Dagster automatically pushes commits and tags to GitHub after each run.

### Step 15: Retry lakeFS Sync Without Rerunning Training

If lakeFS sync fails after Git push succeeds, you can retry just the sync:

```bash
python scripts/sync_version.py --tag v3
```

This does NOT rerun model training — it only re-imports the already-committed DVC data to lakeFS.

### Step 16: Run Tests

```bash
pytest tests/ -v
```

### Step 17: Verify Setup

```bash
python scripts/verify_setup.py
```

### Shutdown

```bash
# Stop Dagster: Ctrl+C in terminal
docker compose -f docker/compose.full.yml down
# Do NOT use "down -v" — it destroys persistent data
```

---

## Dagster Pipeline Features

| Feature | Details |
|---------|---------|
| Job name | `dvc_pipeline_job` |
| Schedule | `every_10_minutes` (cron `*/2 * * * *`, Asia/Kolkata) |
| Sensor | `params_change_sensor` (monitors params.yaml, 30s interval) |
| Quality check | `check_accuracy` (accuracy ≥ 0.80) |
| Concurrency | File-based lock prevents simultaneous runs |
| Git push | Configurable via `GIT_PUSH_ENABLED` |
| lakeFS sync | Automatic after Git commit, idempotent (no duplicate tags) |
| MLflow | Logs params, metrics, artifacts, git SHA, lakeFS commit ref |

---

## MLflow Integration

When `MLFLOW_ENABLED=true`, each pipeline run logs:

| What | Example |
|------|---------|
| Parameters | n_samples, n_features, n_estimators, max_depth |
| Metrics | accuracy, f1, roc_auc, total_rows, train_rows |
| Artifacts | feature_importance.csv, dvc.lock |
| Tags | git_sha, version, lakefs_repo, lakefs_commit, lakefs_tag |

Open http://localhost:5000 to browse experiment runs.

---

## Assignment — Cloud Storage Migration

Switch from MinIO to AWS S3 without changing the ML pipeline:

```bash
# 1. Set in .env:
STORAGE_BACKEND=s3
DVC_REMOTE=s3
AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID=<your-key>
AWS_SECRET_ACCESS_KEY=<your-secret>
S3_BUCKET=<your-bucket>

# 2. Create bucket
aws s3 mb s3://<your-bucket>

# 3. Reconfigure DVC
python scripts/configure_storage.py --backend s3

# 4. Push to S3
dvc push -r s3

# 5. Create new lakeFS repo with S3 namespace
python scripts/init_project.py --project proj-1-s3

# 6. Re-sync all versions
python scripts/migrate_history.py

# 7. Verify
dvc status -c -r s3
dvc pull -r s3
```

The pipeline (`dvc repro` and Dagster) works identically — only storage changed.
