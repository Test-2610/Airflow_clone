# Airflow DAG import audit

Run from the repository root with Python 3.11 or later. No Airflow installation is required.

    python tools/dag_audit/audit.py tools/dag_audit/fixtures
    python tools/dag_audit/audit.py --json path/to/dags
    python -m unittest discover -s tools/dag_audit

The scanner parses Python source without importing it. It reports direct calls to selected
HTTP clients, subprocess functions, Airflow variable and connection lookups, and sleep.
Review each finding before moving work into a task. A call may be intentional.

Exit status is 0 for no findings, 1 for findings and 2 for input errors. Parse errors
go to stderr. Valid files still produce results when another file fails.

## Scope

This is a syntactic check. It examines class bodies, decorators and default arguments.
It skips function bodies, including DAG factories invoked at module scope, and does
not resolve dynamic imports or follow calls. Conditional imports, local rebinding and
comprehensions can cause false positives or missed calls.

## Regression fixtures

The fixtures preserve the original paths and license headers of Apache Airflow example
modules from the local airflow-main source snapshot. They include non-initializer
Python files under example_dags of at most 500 lines. Keep them out of deployed DAG
folders. Their provider dependencies are unnecessary for static analysis.

The regression test scans each original and a copy with a variable lookup appended
in memory. It requires exactly one additional finding without altering the source.
