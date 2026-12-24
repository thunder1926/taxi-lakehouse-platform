# GitHub setup

## Repository metadata

- Recommended name: `taxi-lakehouse-platform`
- About: `A locally reproducible NYC taxi lakehouse using Kafka, Spark Structured Streaming, Iceberg, dbt, and Dagster, with measured backfills, idempotency checks, and a data-quality gate.`
- Topics: `data-engineering`, `apache-kafka`, `apache-spark`, `apache-iceberg`, `dbt`, `dagster`, `lakehouse`, `docker-compose`, `streaming`, `data-quality`

## Create the empty public repository

1. On GitHub, choose **New repository** under the intended account.
2. Set the name to `taxi-lakehouse-platform` and visibility to **Public**.
3. Leave **Add a README**, **Add .gitignore**, and **Choose a license** unchecked. Those files already exist in this export.
4. Create it, then set the About description and topics above.
5. Confirm the default branch is `main` after push and enable CI as a required check if desired.

## Push commands for the owner to run

These are instructions for the owner and were not run by this task. Replace `<owner>` with the GitHub account or organization.

```powershell
Set-Location <path-to-export>
git remote add origin https://github.com/<owner>/taxi-lakehouse-platform.git
git branch -M main
git push -u origin main
```

## Verify CI

Open the repository's **Actions** tab, select **CI**, and confirm the workflow run for the pushed `main` commit completed successfully. Pull requests should also trigger the workflow.

## Screenshots to add

- `docs/images/dagster-asset-graph.png`
- `docs/images/dagster-partition-run-checks.png`
- `docs/images/dagster-partitions.png`

The README contains these paths only in a commented placeholder block until screenshots are supplied.

## Optional GitHub CLI

After creating the empty repository in the web UI, the owner may run:

```powershell
gh repo edit <owner>/taxi-lakehouse-platform --description "A locally reproducible NYC taxi lakehouse using Kafka, Spark Structured Streaming, Iceberg, dbt, and Dagster, with measured backfills, idempotency checks, and a data-quality gate." --add-topic data-engineering --add-topic apache-kafka --add-topic apache-spark --add-topic apache-iceberg --add-topic dbt --add-topic dagster --add-topic lakehouse --add-topic docker-compose --add-topic streaming --add-topic data-quality
```
