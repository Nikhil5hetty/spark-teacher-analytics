# spark-teacher-analytics

PySpark project for teacher dashboards and student performance reporting.

## What it does

- reads students, assignments, and submissions
- cleans and enriches the data
- builds teacher scorecards
- ranks students within each class
- produces assignment-level summary tables

## Project layout

- `data/raw/` - sample CSV input
- `src/teacher_analytics/` - Spark metrics and pipeline code
- `src/notebook/notebook.ipynb` - interactive walkthrough with notebook-local helper functions
- `output/` - generated parquet outputs
- `tests/` - unit tests for the metrics helpers

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
teacher-analytics install-kernel
jupyter lab
```

## Run

```bash
teacher-analytics run
```

## Notebook

Open `src/notebook/notebook.ipynb` with the `Spark Teacher Analytics` kernel. If it is not visible, run `teacher-analytics install-kernel` from the project environment first.

## Outputs

- `output/silver/enriched_submissions`
- `output/gold/teacher_scorecard`
- `output/gold/student_rankings`
- `output/gold/assignment_summary`

## Tests

```bash
pytest
```
