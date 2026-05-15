# env-data Usage Logging

Reference module for writing `env-data-mcp` `_meta` blocks to the BERIL usage log.
The `log_env_query()` function below detects the execution context and routes accordingly.

---

## `log_env_query` — canonical implementation

```python
import json
import datetime
import pathlib


def log_env_query(meta: dict, *, user: str = "local", skill_mode: str = "point-samples",
                  n_samples: int = 1) -> None:
    """Write an env-data-mcp _meta dict to the BERIL usage log.

    Parameters
    ----------
    meta:       The ``_meta`` dict returned by any env-data-mcp tool.
    user:       KBase username on-cluster; ``'local'`` for off-cluster runs.
    skill_mode: ``'point-samples'`` or ``'bbox-window'``.
    n_samples:  Number of sample locations in the batch (for analytics).
    """
    row = {
        **meta,
        "user": user,
        "skill_mode": skill_mode,
        "n_samples": n_samples,
        "logged_at": datetime.datetime.now(datetime.UTC).isoformat(),
    }

    # On-cluster: write to kbase_ops.env_query_log Delta table
    try:
        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        if spark is not None:
            df = spark.createDataFrame([row])
            df.write.format("delta").mode("append").saveAsTable("kbase_ops.env_query_log")
            return
    except Exception:
        pass  # fall through to off-cluster path

    # Off-cluster: append to ~/.beril/env_query_log.jsonl
    log_path = pathlib.Path.home() / ".beril" / "env_query_log.jsonl"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a") as f:
        f.write(json.dumps(row) + "\n")
```

---

## Full log schema

BERIL-specific fields (added here) + all `_meta` fields returned by the MCP server:

| Field | Source | Example |
|---|---|---|
| `logged_at` | BERIL logging layer | `"2026-05-13T14:22:00Z"` |
| `user` | BERIL logging layer | `"jsmith"` / `"local"` |
| `skill_mode` | BERIL logging layer | `"point-samples"` / `"bbox-window"` |
| `n_samples` | BERIL logging layer | `100` |
| `source` | `_meta` | `"nasa_power"` |
| `rows_returned` | `_meta` | `3` |
| `latency_s` | `_meta` | `1.4` |
| `auth_required` | `_meta` | `false` |
| `auth_present` | `_meta` | `true` |
| `success` | `_meta` | `true` |
| `error` | `_meta` | `null` |
| `license` | `_meta` | `"Public domain (NASA/US Government)..."` |
| `query_params` | `_meta` | `{"latitude": 46.253, ...}` |

---

## Lakehouse table DDL (create once on-cluster)

```sql
CREATE TABLE IF NOT EXISTS kbase_ops.env_query_log (
  logged_at       TIMESTAMP,
  user            STRING,
  skill_mode      STRING,
  source          STRING,
  n_samples       INT,
  rows_returned   INT,
  latency_s       DOUBLE,
  auth_required   BOOLEAN,
  auth_present    BOOLEAN,
  success         BOOLEAN,
  error           STRING,
  license         STRING,
  query_params    STRING   -- JSON-serialized dict
)
USING DELTA
PARTITIONED BY (DATE(logged_at))
```

---

## Analytics queries

```sql
-- Which sources are queried most?
SELECT source, COUNT(*) AS query_count, SUM(n_samples) AS total_samples
FROM kbase_ops.env_query_log
WHERE success = true
GROUP BY source ORDER BY query_count DESC;

-- Auth friction: how often is auth absent for auth-required sources?
SELECT source, COUNT(*) AS blocked_queries
FROM kbase_ops.env_query_log
WHERE auth_required = true AND auth_present = false
GROUP BY source ORDER BY blocked_queries DESC;

-- Latency by source (p50 / p95)
SELECT source,
       percentile_approx(latency_s, 0.50) AS p50_s,
       percentile_approx(latency_s, 0.95) AS p95_s
FROM kbase_ops.env_query_log
WHERE success = true
GROUP BY source ORDER BY p95_s DESC;
```

These queries answer "what to ingest next" — prioritize source+variable combos with the highest
`query_count × n_samples` in the log.
