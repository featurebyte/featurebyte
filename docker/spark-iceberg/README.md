# Local Spark + Iceberg warehouse

A local warehouse for the `spark_iceberg` source type and its integration tests:

```
Kyuubi (Spark 4 SQL gateway)  ->  Polaris (Iceberg REST catalog)  ->  MinIO (S3)
```

Local development only. The credentials in `docker-compose.yml` are throwaway defaults.

## Run

```bash
docker compose -f docker/spark-iceberg/docker-compose.yml up -d --wait
```

The first run builds the Kyuubi image from `Dockerfile.kyuubi`, which downloads about 1 GB.
Later runs reuse it.

```bash
docker compose -f docker/spark-iceberg/docker-compose.yml down       # stop, keep data
docker compose -f docker/spark-iceberg/docker-compose.yml down -v    # stop and delete all data
```

Polaris metadata and the Iceberg data files live in the `pgdata` and `minio-data` volumes, so
`down` keeps your tables and `down -v` removes them.

## What it starts

| Service | Host port | Purpose |
|---|---|---|
| Kyuubi (`spark-thrift`) | 10000 | HiveServer2 / Thrift endpoint that FeatureByte connects to |
| Kyuubi REST | 10099 | Health and REST API |
| Spark UI | 4040 | Available once the engine has started |
| Polaris | 8181, 8182 | Iceberg REST catalog, management and health |
| MinIO | 19000, 19001 | S3 API and console |
| Postgres | none | Polaris metadata, reachable only inside the compose network |

Three one-shot services run on start and exit: `minio-init` creates the `warehouse` bucket,
`polaris-bootstrap` initialises Polaris, and `polaris-catalog-init` creates the `warehouse` catalog,
its grants and the `default` namespace. They are safe to run again.

The image contains binaries and jars only (Kyuubi 1.11.1, Spark 4.0.2, Iceberg 1.10.1,
`hadoop-aws` 3.4.1, Java 17). The catalog, endpoints and credentials are mounted from the
`configs:` section of `docker-compose.yml`.

## Run the integration tests against it

The defaults in `tests/integration/conftest.py` already match this stack:

| Variable | Default |
|---|---|
| `SPARK_ICEBERG_HOST` / `SPARK_ICEBERG_PORT` | `localhost` / `10000` |
| `SPARK_ICEBERG_CATALOG` | `iceberg_catalog` |
| `SPARK_ICEBERG_S3_ENDPOINT` | `http://localhost:19000` |
| `SPARK_ICEBERG_STAGING_BUCKET` | `warehouse` |
| `SPARK_ICEBERG_S3_ACCESS_KEY_ID` / `SPARK_ICEBERG_S3_SECRET_ACCESS_KEY` | `admin` / `changeme123` |

```bash
uv run pytest tests/integration/session/test_base.py --source-types spark_iceberg
```

The integration tests also need the MongoDB and Redis from `docker/docker-compose.yml`
(`mongodb`, `redis`); start those separately.

Set `SPARK_ICEBERG_SKIP_TEARDOWN=1` to keep the tables a test run creates.

## Notes

- Kyuubi runs Spark with `spark.master=local[*]` and a 3g driver. Change it with
  `SPARK_DRIVER_MEMORY` when running `docker compose up`.
- The host ports above are fixed, because the test defaults assume them. Stop any other process
  using 10000, 8181 or 19000 first.
- Polaris answers a repeated grant with HTTP 500 "duplicate key". The catalog-init script treats
  that as already applied and fails on any other error.
