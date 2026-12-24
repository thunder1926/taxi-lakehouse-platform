"""Verify default path idempotency: compare phase4_idempotency_checksums against baseline."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_PATH = ROOT / "results/phase4_baseline.json"
IDEM_PATH = ROOT / "results/phase4_idempotency_checksums.json"
OUT_PATH = ROOT / "results/phase4_default_path_idempotency.json"


def main():
    base = json.loads(BASE_PATH.read_text(encoding="utf-8-sig"))
    idem = json.loads(IDEM_PATH.read_text(encoding="utf-8-sig"))

    comp = {}
    all_match = True
    for name, t_base in base["tables"].items():
        t_idem = idem["tables"][name]
        rc_match = (t_base["row_count"] == t_idem["row_count"])
        cs_match = (t_base["business_hash_sum"] == t_idem["business_hash_sum"])
        cols_match = (t_base["business_columns"] == t_idem["business_columns"])
        if not (rc_match and cs_match and cols_match):
            all_match = False
        comp[name] = {
            "row_count_baseline": t_base["row_count"],
            "row_count_idempotent": t_idem["row_count"],
            "row_count_match": rc_match,
            "hash_baseline": t_base["business_hash_sum"],
            "hash_idempotent": t_idem["business_hash_sum"],
            "hash_match": cs_match,
            "columns_match": cols_match,
        }

    out = {
        "status": "passed" if all_match else "failed",
        "all_tables_match_baseline": all_match,
        "comparison": comp,
    }
    OUT_PATH.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {OUT_PATH}")
    print(f"All tables match baseline: {all_match}")
    for name, c in comp.items():
        print(f"  {name}: count {c['row_count_idempotent']} (match: {c['row_count_match']}), hash match: {c['hash_match']}")
    return 0 if all_match else 1


if __name__ == "__main__":
    raise SystemExit(main())
