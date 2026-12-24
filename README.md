# Observability Monitoring Solution

Monitors data pipelines on Snowflake and Databricks. A Python exporter turns finished queries and
jobs into metrics, logs and traces, and sends them through OpenTelemetry to Prometheus, Loki and
Grafana.

> Re-implementation. The original project files were lost in a drive failure. It runs on simulated
> pipeline runs by default and contains no company data or credentials.

```
Snowflake  --\                              /--> Prometheus --\
              exporter --> OTel Collector --                    --> Grafana
Databricks --/                              \--> Loki --------/
```

## Try it

```bash
GRAFANA_PASSWORD=choose-one docker compose up --build
```

Open http://localhost:3000 (user `admin`) and choose the **Pipeline monitoring** dashboard. Rate
panels need a few minutes of data.

## Data models

| Signal  | Snowflake view                         | One row per               |
|---------|----------------------------------------|---------------------------|
| Metrics | `observability.fct_pipeline_metrics`   | warehouse and hour        |
| Logs    | `observability.fct_pipeline_logs`      | failed query              |
| Traces  | `observability.fct_pipeline_traces`    | query, grouped by session |

Run the files in `sql/` in order, with a role that can read `SNOWFLAKE.ACCOUNT_USAGE`.

## Real sources

Set `OBS_SOURCES=snowflake,databricks` and supply:

- **Snowflake:** `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_WAREHOUSE`,
  `SNOWFLAKE_PRIVATE_KEY_FILE`
- **Databricks:** `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_TOKEN`

`ACCOUNT_USAGE` views arrive late, so set `OBS_LAG_MINUTES=45`.

## Deploy to Azure

```bash
az acr build -r <REGISTRY> -t obsexport:0.1.0 .
kubectl apply -f k8s/exporter.yaml   # after filling in the placeholders
```

The Snowflake key is mounted from Key Vault through the CSI driver, using workload identity.

## Limitations

- The Compose file has been validated but the full stack has not been run end to end yet.
- The Snowflake, Databricks and AKS paths are tested only with fakes or for valid syntax, not
  against live accounts.
- The local stack has no trace store. Add Grafana Cloud or Tempo in `config/collector.yml`.
- The poll position is kept in memory, so runs that finish while the exporter is down are missed.
