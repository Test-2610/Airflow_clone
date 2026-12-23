# Check task dependencies for cycles

Save a single DAG's dependencies as a UTF-8 JSON object in `tasks.json`.
Each key is a task ID and its value lists the immediate upstream task IDs.
Include root tasks with empty lists.

```json
{"extract": [], "transform": ["extract"], "load": ["transform"]}
```

Run `python tools/check_dag_cycles.py tasks.json` with Python 3.9 or newer.
The checker reads only the supplied map. It does not import DAG files or require Airflow.

The command exits with 0 for an acyclic graph, 1 for a cycle, or 2 for invalid
input or a file error. Adding "load" to the upstream list of "extract" in the
example creates a cycle. The checker prints one cycle in execution order.

Run the tests with `python tools/test_check_dag_cycles.py`.
