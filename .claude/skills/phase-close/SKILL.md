---
name: phase-close
description: Close a project phase - tests, leakage audit, results verification, STATUS.md, PR, merge and tag.
---
1. `make test` and `uv run ruff check .` must pass.
2. Run the `leakage-auditor` agent on the phase's changes; fix HIGH findings before continuing.
3. If the phase produced numbers in docs/reports, run `results-verifier` on them; fix mismatches.
4. Update `docs/STATUS.md` (phase, what works, what's missing, commands to resume).
5. `git add -A && git commit` on the phase branch `phase-N-<slug>`; `git push -u origin HEAD`;
   `gh pr create` with the evidence (tests, key numbers + run_ids, audit verdicts) in the body;
   wait for CI (`gh pr checks --watch`), then `gh pr merge --merge --delete-branch`.
6. `git switch main && git pull && git tag phase-N && git push origin phase-N`.
