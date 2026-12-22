# Check for repeated DAG IDs

Run `python tools/check_dag_ids.py path/to/dags` with Python 3.11 to scan
Python files recursively without executing them. Each repeated ID is
printed with its relative paths and line numbers.

The checker recognizes module-level imports such as
`from airflow.sdk import DAG, dag`, including aliases. It checks literal
strings in the first DAG constructor argument or the dag_id keyword
of a constructor or @dag decorator.

Treat findings as candidates for review. The checker includes declarations
inside inactive branches and uncalled functions. It does not resolve
shadowed names, module-qualified calls, generated IDs, implicit decorator
IDs or .airflowignore rules.

Exit codes are 0 for no repeats, 1 for repeats and 2 for invalid arguments
or file read or parse errors. File errors take precedence over repeats.

Run tests with `python -m unittest discover -s tools`.
