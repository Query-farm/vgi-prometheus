<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Prometheus Metrics With PromQL and SQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-prometheus/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-prometheus/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-prometheus/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-prometheus?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/prometheus/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-prometheus</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Prometheus answers PromQL, but the answer is a JSON tree that dashboards draw and nothing else
can join. This worker turns any **Prometheus-compatible HTTP API** into SQL tables in DuckDB:
run PromQL and get typed rows, filter stored samples with a `WHERE` clause that becomes a
PromQL selector, audit cardinality, targets, rules and alerts, and join it all with your
Parquet, CSV or warehouse tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/prometheus/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'prometheus' AS prometheus (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-prometheus'
);

-- Current temperature of every node at one site at a fixed time
SELECT instance, value
FROM prometheus.main.query(
  'fixture_temperature_celsius{site="ams"}',
  time := TIMESTAMPTZ '2026-01-01 00:15:00+00'
)
ORDER BY instance;

-- How many targets are up per job right now
SELECT labels['job'] AS job, value AS targets_up
FROM prometheus.main.query('sum by (job) (up)')
ORDER BY job;

-- Six-hour average and peak temperature per node at one-minute resolution
SELECT instance, avg(value) AS avg_c, max(value) AS max_c
FROM prometheus.main.query_range(
  'fixture_temperature_celsius',
  TIMESTAMPTZ '2026-01-01 00:00:00+00',
  TIMESTAMPTZ '2026-01-01 06:00:00+00',
  60
)
GROUP BY instance
ORDER BY instance;
```

## Secrets and configuration

Every function that calls a server reads a DuckDB secret of type `prometheus`:

| Field | Meaning |
|---|---|
| `BASE_URL` | Server root; `/api/v1/...` is appended. `http://prometheus:9090`, `https://prometheus-prod-01-eu-west-0.grafana.net/api/prom`, `http://mimir:8080/prometheus`, `http://victoria:8428`. |
| `BEARER_TOKEN` | Sent as `Authorization: Bearer …`. Redacted. |
| `USERNAME` / `PASSWORD` | Basic auth (Grafana Cloud: instance id and API key). Password redacted. |
| `TENANT_ID` | Sent as `X-Scope-OrgID` (Mimir, Cortex, Thanos receive multi-tenancy). |
| `EXTRA_HEADERS` | JSON object of extra request headers, e.g. `'{"X-Custom": "v"}'`. Redacted. |

```sql
-- Grafana Cloud
CREATE SECRET grafana (TYPE prometheus, BASE_URL 'https://prometheus-prod-01-eu-west-0.grafana.net/api/prom',
                       USERNAME '123456', PASSWORD 'glc_...');
-- Mimir, one tenant
CREATE SECRET mimir (TYPE prometheus, BASE_URL 'http://mimir:8080/prometheus', TENANT_ID 'team-a');

SELECT * FROM prometheus.main.build_info(secret_name := 'mimir');
```

With several secrets, pick one per call with `secret_name := '...'`. Credentials never enter
table-function state or logs. Requests that get 429, 502, 503 or 504 are retried with
exponential backoff, honouring `Retry-After`; other errors carry the HTTP status and the
server's `errorType` and message.

## Documentation

- **[Orchard: Query Prometheus Metrics With PromQL and SQL](https://query.farm/products/orchard/connectors/prometheus/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/prometheus/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
