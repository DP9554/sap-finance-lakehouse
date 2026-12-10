# SAP ECC Finance to Apache Iceberg (AWS Glue 5.0)

Portfolio-grade **synthetic** SAP ECC-shaped finance pipeline. No customer or SAP data is included. BKPF document headers and BSEG journal lines feed Iceberg bronze/silver/gold; SKA1-like GL account master feeds SCD type 2 history. The SKA1 source is included because BKPF/BSEG alone do not carry master-account descriptions or change history.

## Architecture

`synthetic CSV (BKPF, BSEG, SKA1) -> Iceberg bronze MERGE -> Iceberg silver MERGE -> DQ checks -> ops.dq_audit -> gold SCD2 + fact MERGE -> ops.publication`

**Write-audit-publish contract:** silver writes are candidate writes. On failed checks, an audit FAIL is recorded and gold writes and publication are blocked. On success, gold is updated, then a publication marker is written. **Important:** this is not a multi-table atomic transaction. Readers should use the publication marker and operational controls; a crash after partial gold updates can leave intermediate state. For strict cross-table atomic visibility, use versioned run-specific gold tables/views with an external atomic pointer, or a transactional serving layer. No automatic rollback is claimed.

## Stack
- AWS Glue **5.0**, Spark **3.5.4**, Python **3.11**, Iceberg **1.7.1**, Iceberg format v2.
- AWS Glue Data Catalog and S3, Spark SQL `MERGE INTO`.
- pytest (25 deterministic unit tests), Docker, GitHub Actions with AWS OIDC deploy.

## Quick start

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install '.[test]'
pytest -q
python -m sap_finance.generate --out data --documents 100 --seed 42
# Docker alternative:
docker compose run --build tests
docker compose run --build generator
```

## Glue deployment
1. Create an S3 warehouse bucket, input prefix, IAM role with least-privilege S3/Glue permissions, and Glue job using **GlueVersion=5.0**. Provisioning is intentionally outside this repository; the CI deploy step updates an **existing** job.
2. Upload generated `BKPF.csv`, `BSEG.csv`, `SKA1.csv` to one S3 prefix, e.g. `s3://YOUR-BUCKET/input/`.
3. Set job parameters:
   - `--datalake-formats` = `iceberg`
   - `--source` = `s3://YOUR-BUCKET/input`
   - `--catalog` = `glue_catalog`
   - `--conf` = `spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.glue_catalog.warehouse=s3://YOUR-BUCKET/warehouse/ --conf spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog --conf spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO`
4. Upload `src/sap_finance/pipeline.py` as the Glue script and start the job. The job's script is self-contained (does not import the package's domain module).
5. GitHub Actions deployment requires repository secret `AWS_DEPLOY_ROLE_ARN` and variables `AWS_REGION`, `ARTIFACT_BUCKET`, `GLUE_JOB_NAME`; configure an AWS OIDC trust policy restricted to this repository/branch and a protected `production` environment. CI never stores long-lived AWS keys.

## Data semantics
- BKPF key: `MANDT, BUKRS, BELNR, GJAHR`.
- BSEG key: header key + `BUZEI`.
- GL master natural key: `MANDT, KTOPL, SAKNR`.
- `SHKZG=S` debit positive, `H` credit negative. `DMBTR` is assumed local-currency amount; the sample uses USD throughout.
- SCD2 `[VALID_FROM, VALID_TO)` with `IS_CURRENT`. Changes to `TXT50` or `KTOKS` close prior current rows. Same-date or retroactive changed master records are rejected. Input is assumed one effective master snapshot per run.
- DQ: nonempty, required header fields, valid line amounts/sides, no orphan lines, balanced documents, referenced GL accounts.
- Bronze and silver use upserts; deletes, reversals, CDC sequencing, SAP-specific currency precision, historical late arrivals, multi-currency reconciliation and account chart assignment are deliberately out of scope.

## Test scope and limits
The 25 pytest tests exercise pure finance validation and deterministic data generation. They **do not** constitute Spark/Iceberg integration tests. A real Glue 5.0 staging smoke test (including MERGE, SCD2 rerun, failure injection, permissions and recovery) is required before production use.

## References
- https://docs.aws.amazon.com/glue/latest/dg/release-notes.html
- https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html
- https://iceberg.apache.org/docs/1.7.0/spark-writes/
