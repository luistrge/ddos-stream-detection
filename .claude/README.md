# `.claude/` — how the AI agents were organized

The project was built with [Claude Code](https://claude.com/claude-code) working as an **orchestrator**
with a team of sub-agents, under rules written by the authors. This folder holds that setup, so that
anyone can see (and reuse) how the work was split, what each agent was allowed to do, and which rules
were enforced mechanically rather than by trust.

The brief given to the orchestrator is [`docs/PROMPT_CLAUDE_CODE.md`](../docs/PROMPT_CLAUDE_CODE.md);
the rules every agent reads first are in [`CLAUDE.md`](../CLAUDE.md).

## 1. Roles

```
                 ┌──────────────────────────────────────────────┐
                 │  Main session — orchestrator (Opus, high)    │
                 │  plans phases · designs experiments ·        │
                 │  interprets results · decides · writes paper │
                 └───────┬───────────────┬──────────────┬───────┘
          delegates work │   asks facts  │  asks audits │
        ┌────────────────┘               │              └──────────────────────────┐
        ▼                                ▼                                         ▼
 implementer (Sonnet, medium)   Explore (Haiku, low)          read-only auditors
 one specified milestone +      log-reader (Haiku, low)       results-verifier (Sonnet, medium)
 its tests → evidence summary   → short answers, file:line    leakage-auditor  (Opus, high)
                                                              claim-auditor    (Opus, high)
```

| Agent file | Model / effort | Tools | Purpose |
|---|---|---|---|
| [`agents/implementer.md`](agents/implementer.md) | Sonnet / medium | all | Implements exactly one milestone that the orchestrator has already specified (code + tests), and returns a short summary with evidence (tests run, numbers, paths). It re-reads the hard rules before starting. |
| [`agents/Explore.md`](agents/Explore.md) | Haiku / low | Read, Grep, Glob, Bash | Finds code and facts and answers with `path:line` references, never dumping files. |
| [`agents/log-reader.md`](agents/log-reader.md) | Haiku / low | Read, Grep, Bash | Reads long Spark, Kafka, Docker or experiment logs and returns ≤ 15 lines: status, first real error, likely cause, key numbers. |
| [`agents/results-verifier.md`](agents/results-verifier.md) | Sonnet / medium | read-only | Extracts every number of a text (paper, PR, report) and checks value, rounding and units against `results/` and the run that produced it. |
| [`agents/leakage-auditor.md`](agents/leakage-auditor.md) | Opus / high | read-only | Audits for forbidden features, labels on the online path, non-causal computation, thresholds fitted on future data and test-day use for tuning. |
| [`agents/claim-auditor.md`](agents/claim-auditor.md) | Opus / high | read-only | Checks every generalization or attribution of the paper against the cited PDFs in `refs/` and against `results/`: supported, partial (with a scoped rewording) or unsupported. |

### Why this split

- **Judgment stays with the strongest model.** Deciding what to test, reading results critically and
  writing claims are where errors are most expensive, so they stay in the main session.
- **Bounded work goes to cheaper models.** A milestone that is fully specified (inputs, outputs, tests)
  can be implemented by a mid-size model; finding a function or summarizing a log needs a small one.
- **Auditors are independent and read-only.** They did not write the code or the text they check, cannot
  modify it, and report findings with evidence; the orchestrator fixes them and records the fix.
- **Context hygiene.** Long outputs (logs, CSVs, PDFs) never enter the main context: they go to files and
  are read by an agent that returns a summary. This kept the orchestrator focused over a multi-day run.

### What the audits found (and changed)

| Audit | Output | Effect |
|---|---|---|
| Leakage audit 1 | split boundary 0.37 s late, missing guards | fixed, experiments re-run |
| Leakage audit 2 | test-day recall partly memorization | novelty breakdown added to the paper (D-016) |
| Methodology review | `docs/METHOD_REVIEW.md` (3 blockers, 11 major) | true-alarm metric, fair baselines, 20 seeds, FPR constraint (D-017) |
| Claim audit | `docs/CLAIMS_AUDIT.md` (142 claims) | unsupported generalizations rewritten or removed (professor's feedback) |
| Results verification | `docs/RESULTS_VERIFICATION.md` + RQ2 pass | every mismatch corrected (e.g. replayed slices are 5 min, not 15) |
| Leakage audit on the Spark engine | no blocker/major | in-sample flood slice declared in the paper and `docs/LIMITATIONS.md` |

## 2. Hooks (rules enforced mechanically)

Configured in [`settings.json`](settings.json):

| Hook | When | What it does |
|---|---|---|
| [`hooks/guard_paths.sh`](hooks/guard_paths.sh) | before any Write/Edit | Blocks writes to `data/raw/` (raw dataset), `paper/entrega2/` (graded paper) and `refs/` (reviewed PDFs). |
| [`hooks/post_edit_py.sh`](hooks/post_edit_py.sh) | after editing a `.py` file | Runs `ruff check --fix` on it; if the file is under `src/`, also runs the fast test suite. A failure is reported back to the agent, which must fix it before continuing. |

## 3. Permissions

`settings.json` pre-approves the routine commands (`make`, `uv`, `pytest`, `ruff`, git without force,
`gh pr`, `docker compose`, LaTeX) and **denies** reading `.env` files, force-pushing and deleting
`data/`. Anything else asks a human.

## 4. Skills (standard procedures)

| Skill | Steps |
|---|---|
| [`skills/run-experiment`](skills/run-experiment/SKILL.md) | Write/choose the YAML (with seed) → write the **hypothesis** in `docs/EXPERIMENTS.md` before running → run `python -m ddos.run` (log to file, background if long) → read only `metrics.json` → append **result** (with run_id) and **decision**. Test-day configs must be frozen and logged as [TEST-DAY ACCESS]. |
| [`skills/phase-close`](skills/phase-close/SKILL.md) | Tests and lint green → leakage audit → results verification → update `docs/STATUS.md` → commit, PR with evidence, merge → tag `phase-N`. |

## 5. Practical notes

- Project agents are loaded only when a session starts. In a session where they were missing, the
  orchestrator used a general-purpose agent with the same model and the agent file's instructions pasted
  in (noted in `CLAUDE.md`).
- Long jobs (the RQ2 campaign, ~9 h) ran as background processes independent of the session, with
  `caffeinate` to keep the laptop awake, done-markers in `results/markers/` and logs in `results/logs/`.
- When the context was compacted, the orchestrator re-read `CLAUDE.md`, `docs/STATUS.md` and
  `docs/DECISIONS.md` before continuing; `docs/STATUS.md` is written so that work can resume from it alone.
