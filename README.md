# MLOps Lab — Full Stack with Dagster + MLflow

**Level 2 — Everything from Level 1 plus pipeline automation and experiment tracking.**

Builds on Level 1 (DVC + lakeFS) by adding Dagster for orchestration and MLflow for experiment tracking.

## Author

**Vivek** — School of Core AI

---

## What You Will Learn

**From Level 1 (prerequisite):**
- DVC data versioning with content-addressed hashes
- Push/pull artifacts to MinIO
- lakeFS dataset browsing with version tags
- CSV preview and DuckDB queries on historical versions

**New in Level 2:**
- How Dagster automates the pipeline with schedules and sensors
- How quality gates prevent publishing bad models (accuracy >= 0.80)
- How lakeFS sync happens automatically after each pipeline run
- How MLflow logs parameters, metrics, and model artifacts
- How all four web interfaces work together
- How to push versions to GitHub automatically
- How to rollback to any version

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

> **All commands are in `commands_step_by_step.txt` — copy-paste ready.**

### Step 1: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 2: Configure Environment

```bash
copy .env.example .env
```

Edit `.env`:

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
GITHUB_REPO_URL=https://github.com/scai-learning-hub/dvc-lakefs-dagster-lab.git
GITHUB_TOKEN=ghp_yourtoken
```

### Step 3: Start Full Docker Stack

```bash
docker compose -f docker/compose.full.yml --env-file .env up -d
docker compose -f docker/compose.full.yml ps
```

### Step 4: Create lakeFS Admin (first time only)

```bash
docker exec mlops-lakefs lakefs superuser -c /home/lakefs/.lakefs.yaml --user-name admin --access-key-id AKIAIOSFOLKFSSAMPLES --secret-access-key "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
```

### Step 5: Configure Storage and Initialize lakeFS

```bash
python scripts/configure_storage.py --backend minio
python scripts/init_project.py --project proj-1
```

### Step 6: Run Pipeline Manually (first time)

```bash
dvc repro
dvc push -r minio
dvc metrics show
```

### Step 7: Sync to lakeFS Manually (first time)

```bash
python scripts/sync_version.py --tag v1
```

---

## Git + GitHub Setup

### Step 8: Migrate Git Remote to GitHub

```bash
python scripts/migrate_git_remote.py --github-url https://github.com/scai-learning-hub/dvc-lakefs-dagster-lab.git
```

### Step 9: Push All Branches and Tags

```bash
python scripts/migrate_git_remote.py --github-url https://github.com/scai-learning-hub/dvc-lakefs-dagster-lab.git --push
```

This pushes:
- All branches (main, level-1, level-2)
- All tags (v1, v2, v3, ...)
- DagsHub remote preserved as `dagshub` reference

### Step 10: Verify Git Remotes

```bash
git remote -v
git tag
git log --oneline --decorate -10
```

---

## Dagster Automation

### Step 11: Start Dagster

```bash
dagster dev -f orchestration/pipeline.py -p 3000
```

Open http://localhost:3000

### Step 12: Understand the Pipeline

The `dvc_pipeline_job` contains 8 assets:

```
dvc_pipeline_run        -> Run DVC pipeline (dvc repro)
       |
dvc_push_data           -> Push artifacts to MinIO (dvc push)
       |
pipeline_metrics        -> Read accuracy, f1, roc_auc
pipeline_data_metrics   -> Read row counts, feature stats
pipeline_params         -> Read params.yaml
       |
git_version_push        -> Git commit + tag (auto-incremented)
       |
lakefs_sync             -> Import DVC data to lakeFS + create tag
       |
mlflow_log_run          -> Log params, metrics, artifacts to MLflow
```

**Quality gate:** `check_accuracy` verifies accuracy >= 0.80.
**Concurrency lock:** Prevents simultaneous pipeline runs.

### Step 13: Run Pipeline via Dagster UI

1. Open http://localhost:3000
2. Go to **Overview** -> find `dvc_pipeline_job`
3. Click **Launch Run**
4. Watch each asset execute in sequence
5. When complete, status should be **Success**

### Step 14: View Results in All UIs

| UI | URL | What to check |
|----|-----|---------------|
| Dagster | http://localhost:3000 | Run status, timing, asset lineage |
| lakeFS | http://localhost:8000 | New version tag with dataset files |
| MLflow | http://localhost:5000 | Experiment run with metrics and artifacts |
| MinIO | http://localhost:9001 | Physical DVC hash objects |
| GitHub | your-repo-url | New commit + tag (if push enabled) |

### Step 15: Scheduled Execution

The `every_10_minutes` schedule runs automatically:
- Cron: `*/2 * * * *`
- Timezone: `Asia/Kolkata`

Check the **Automation** tab in Dagster UI.

### Step 16: Sensor-Triggered Execution

```bash
# Edit params.yaml — change any parameter
notepad params.yaml
```

The `params_change_sensor` detects the change and auto-triggers a run within 30 seconds.

---

## Version Management

### Step 17: Create a New Version Manually

```bash
dvc repro
dvc push -r minio
git add -A
git reset .env
git commit -m "v2: changed n_samples to 1000"
git tag v2
python scripts/sync_version.py --tag v2
```

### Step 18: Push New Version to GitHub

```bash
git push origin main
git push origin v2
```

### Step 19: Migrate All Historical Versions to lakeFS

```bash
python scripts/migrate_history.py
```

### Step 20: Enable Auto Git Push (Optional)

In `.env`:

```env
GIT_PUSH_ENABLED=true
GITHUB_REPO_URL=https://github.com/scai-learning-hub/dvc-lakefs-dagster-lab.git
GITHUB_TOKEN=ghp_yourtoken
```

Now Dagster automatically pushes commits and tags to GitHub after each run.

### Step 21: Retry lakeFS Sync Without Rerunning Training

If lakeFS sync fails after Git push:

```bash
python scripts/sync_version.py --tag v2
```

This only re-imports DVC data to lakeFS — no model retraining.

---

## Rollback

### Step 22: List All Versions

```bash
git tag
git log --oneline --decorate -10
```

### Step 23: Rollback to Any Version

```bash
# Rollback to v2
git checkout v2
dvc checkout

# Verify data changed
dvc metrics show
```

### Step 24: Go Back to Latest

```bash
git checkout main
dvc checkout
```

### Step 25: View Data at Any Version in lakeFS (No Rollback Needed)

Open http://localhost:8000 -> proj-1 -> Tags -> click any version -> data/raw/dataset.csv

You see the data at that version without changing your working tree.

---

## Browse and Compare in lakeFS

### Step 26: Browse Dataset Versions

http://localhost:8000 -> proj-1 -> Tags -> select version -> navigate to data files

### Step 27: Preview CSV with DuckDB

Click any CSV file in lakeFS. The DuckDB query box appears:

```sql
SELECT * FROM READ_CSV('lakefs://proj-1/v1/data/raw/dataset.csv', AUTO_DETECT = TRUE) LIMIT 20
```

Click **Execute** to run custom SQL queries.

### Step 28: Compare Two Versions

http://localhost:8000 -> proj-1 -> **Compare** tab -> select two tags (e.g., v1 vs v3)

### Step 29: Download Historical Files

In lakeFS, click any file -> download button.

### Step 30: Check File Metadata

File listing shows: name, size, last modified. Click commit ID to see Git SHA metadata.

---

## DVC Commands Reference

```bash
dvc status              # pipeline status
dvc status -c -r minio  # check MinIO sync
dvc metrics show         # display metrics
dvc diff v1 v3          # diff between versions
dvc pull -r minio        # download from MinIO
dvc push -r minio        # upload to MinIO
dvc remote list          # list configured remotes
```

---

## Testing and Verification

```bash
pytest tests/ -v
python scripts/verify_setup.py
```

---

## Shutdown

```bash
# Stop Dagster: Ctrl+C in terminal
docker compose -f docker/compose.full.yml down
# Do NOT use "down -v" — it destroys persistent data
```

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
