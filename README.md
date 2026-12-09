# MLOps Learning Hub — DVC + lakeFS + Dagster + MLflow

A step-by-step MLOps lab for learning data versioning, dataset browsing, pipeline automation, and experiment tracking.

## Author

**Vivek** — School of Core AI

---

## Learning Path

This repository has two branches for incremental learning:

### Level 1 — DVC + lakeFS (Data Versioning & Browsing)

**Branch:** `level-1`

| Component | Included |
|-----------|----------|
| Git + GitHub | ✅ |
| DVC | ✅ Data versioning |
| MinIO | ✅ S3-compatible storage |
| lakeFS | ✅ Dataset browser UI |
| Dagster | ❌ |
| MLflow | ❌ |

**What you learn:**
- DVC data versioning with content-addressed hashes
- Push/pull artifacts to MinIO
- lakeFS dataset browsing with version tags
- CSV preview and DuckDB queries on historical versions
- Rollback to any version with Git + DVC

```bash
git checkout level-1
```

---

### Level 2 — Full Stack (Dagster + MLflow)

**Branch:** `level-2`

| Component | Included |
|-----------|----------|
| Git + GitHub | ✅ |
| DVC | ✅ Data versioning |
| MinIO | ✅ S3-compatible storage |
| lakeFS | ✅ Dataset browser UI |
| Dagster | ✅ Pipeline automation |
| MLflow | ✅ Experiment tracking |

**What you learn (additional):**
- Dagster automation with schedules and sensors
- Quality gates (accuracy ≥ 0.80)
- Automatic lakeFS sync after each run
- MLflow experiment tracking with metrics and model artifacts
- All four web interfaces working together

```bash
git checkout level-2
```

---

## Quick Start

```bash
# Clone this repo
git clone https://github.com/scai-learning-hub/dvc-lakefs-dagster-lab.git
cd dvc-lakefs-dagster-lab

# Start with Level 1
git checkout level-1
# Follow the README in that branch

# When ready for Level 2
git checkout level-2
# Follow the README in that branch
```

## Service Ports

| Service   | Port  | Level 1 | Level 2 |
|-----------|-------|---------|---------|
| lakeFS    | 8000  | ✅      | ✅      |
| MinIO UI  | 9001  | ✅      | ✅      |
| Dagster   | 3000  | ❌      | ✅      |
| MLflow    | 5000  | ❌      | ✅      |

## Architecture

```
Level 1:
  GitHub → DVC → MinIO → lakeFS (browser UI)

Level 2:
  GitHub → Dagster → DVC → MinIO → lakeFS (browser UI)
                    ↓
                  MLflow (experiment tracking)
```

## Assignment

Both levels include an assignment to switch storage from MinIO to AWS S3 without changing the ML pipeline.
