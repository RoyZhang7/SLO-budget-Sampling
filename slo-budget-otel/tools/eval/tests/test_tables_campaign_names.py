"""tables.py counts only campaign-named run directories (v<volume>-<scenario>-<arm>-s<seed>): a validation run of the same
configuration (val-*, val2-*) is never folded into the campaign row (user, 2026-11-27)."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
EVAL = os.path.dirname(HERE)
for p in (EVAL, HERE):
    if p not in sys.path:
        sys.path.insert(0, p)

import fixture  # noqa: E402


def test_validation_runs_stay_out_of_the_campaign_rows(tmp_path):
    root = str(tmp_path)
    rd = fixture.make_run(root, arm="chosen")
    subprocess.run([sys.executable, os.path.join(EVAL, "eval_run.py"), rd, "--sim", os.path.join(EVAL, "..", "..", "..", "slo-budget-sim"),
                    "--callgraph", os.path.join(rd, "callgraph.json"), "--no-recon"], capture_output=True, text=True, check=True)
    # the same configuration validated before the campaign, twice: both carry the summary of a seed-1 run
    for prefix in ("val-", "val2-"):
        shutil.copytree(rd, os.path.join(root, prefix + os.path.basename(rd)))
    tables = [sys.executable, os.path.join(EVAL, "tables.py"), root, "--volume", "0.12", "--seeds", "1"]
    out = subprocess.run(tables, capture_output=True, text=True, check=True).stdout
    row = next(ln for ln in out.splitlines() if ln.startswith("| chosen | saturated |"))
    assert row.split("|")[3].strip() == "1", row          # one seed, not three
    assert "MIXED" not in row
    # the campaign row itself is still there once the validation copies are the only runs left
    shutil.rmtree(rd)
    out2 = subprocess.run(tables, capture_output=True, text=True, check=True).stdout
    assert "| chosen |" not in out2
