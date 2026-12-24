# Security and local configuration

## Secrets

Do not commit `.env`, keys, tokens, passwords, or credentials. `.env` is ignored; `.env.example` contains the visibly fake `change-me-local-only-*` values. The Compose stack accepts S3 credentials through environment variables and does not embed credentials directly in its YAML. The private repository scan found 375 generic-api-key candidates; triage classified all 375 as synthetic Phase 5 partition identifiers (0 real secrets, 0 unknown). The public export uses narrowly scoped path-and-rule allowlists for the inspected evidence, helper, and test only; final export worktree and one-commit history scans are summarized in `docs/security-scan-summary.json`.

The local development stack has historically run with static SeaweedFS S3 credentials supplied by the ignored local `.env`. These are local-only defaults, not production credentials. Do not reuse them outside this laptop. Existing SeaweedFS volumes and services may depend on the currently configured values; changing them requires coordinated credential/config rotation and validation of the existing volume, so they were not changed as part of publication preparation. The tracked `.env.example` now uses fake placeholders.
`compose.yaml` references S3 credential environment variables but contains no literal credential values. The `.env.example` placeholders are safe for Compose syntax checks; the ignored `.env` provides the active local values.
## Before any real deployment

- Replace the local SeaweedFS access and secret keys with generated credentials from a secret manager; rotate any local credentials if they were ever exposed.
- Enable TLS and authentication for Kafka, the Iceberg REST catalog, Spark Thrift, Dagster, and the S3-compatible endpoint; restrict network exposure and apply least-privilege policies.
- Set production passwords and encryption/secrets-management policies for all service credentials and persistent volumes.
- Review Docker image provenance, pin images by digest for deployment, scan dependencies and container images, and protect CI secrets.
- Review TLC data usage terms before redistribution or deployment. Data files are not included in this repository.

The repository is a local development portfolio, not a production-hardened deployment. Scanner findings need human review; a clean scanner result is not proof that the repository contains no secrets.

Pinned Python dependency license review is recorded in `results/phase7_dependency_licenses.json`. The review found no GPL-family or other identified restrictive license among the pinned requirements; `python-dateutil` is dual Apache-2.0 OR BSD-3-Clause. License references: [Colorama 0.4.6 on PyPI](https://pypi.org/project/colorama/0.4.6/), [dbt-spark project metadata](https://github.com/dbt-labs/dbt-spark/blob/main/pyproject.toml), [kafka-python 2.2.15 on PyPI](https://pypi.org/project/kafka-python/2.2.15/), and [python-dateutil 2.9.0 on PyPI](https://pypi.org/project/python-dateutil/2.9.0/).


## Export scan

The final public-export working-tree and one-commit history scans reported zero residual findings with the narrowly scoped allowlist in .gitleaks.toml. Detailed redacted scan counts are in docs/security-scan-summary.json.