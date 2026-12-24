# Handoff — public source export

## Snapshot

This directory is a clean export from the private `de-platform` working tree. It has no inherited history or remote. Its Git history contains exactly one commit, titled `Initial public release`.

The local CI check passed in Python 3.12.16: Ruff passed, 50 non-integration tests passed, 24 integration tests were deselected, dbt parse passed, and Compose config passed. The source mount was read-only and `.env` was a temporary copy of `.env.example`. This task did not start the Compose stack from the export and did not change real tables, `taxi.trips.raw`, or the Spark checkpoint. Historical verification evidence retained under `results/` is summarized in the phase reports. Large raw files and local runtime artifacts are omitted; see [PUBLISHING_NOTES.md](PUBLISHING_NOTES.md).

## Fresh-clone commands

```powershell
Copy-Item .env.example .env
python scripts/download_data.py
python scripts/download_data.py --check
python -m pytest -q tests
ruff check .
docker compose --env-file .env.example config -q
```

To run the stack, see the start and Dagster instructions in [README.md](../README.md). Review data-use terms in [DATA.md](DATA.md) before redistribution.

## Remaining publication work

- Review whether the README needs a clearer project diagram and first-run flow.
- Repeat a fresh-clone test on a clean machine after the export is published.
- Set GitHub repository description, topics, default branch, and visibility; configure branch protection and CI checks.
- Review tracked spike and agent-brief content for public suitability.
