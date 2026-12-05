# `docs/` — the project's written record

These files are the memory of the project: what was promised, what was decided and why, what was run
and what came out, what cannot be fixed, and what the audits found. They were kept up to date during the
work (not written afterwards), so they also document the process.

| File | What it contains | When it was written |
|---|---|---|
| [`PROMPT_CLAUDE_CODE.md`](PROMPT_CLAUDE_CODE.md) | The original brief (in Spanish): goals, hard rules, known limitations, phases, agent setup, paper requirements. | Before starting |
| [`CONTEXT.md`](CONTEXT.md) | Summary of what Entrega 2 (the graded state-of-the-art paper) commits to: problem, RQs, dataset figures, related work, gaps, mandatory evaluation practices, professor's feedback. | Phase 0 |
| [`SPEC.md`](SPEC.md) | Milestones and hypotheses per RQ, experiment design, out-of-scope items, end-to-end check per milestone. | Phase 0 |
| [`DECISIONS.md`](DECISIONS.md) | Decision log D-001 … D-019: what was decided, the alternatives, and why (e.g. D-010 temporal split, D-014 final design, D-017 protocol after the methodology review, D-018 RQ2 measurement, D-019 exclusion reasons). | Continuously |
| [`EXPERIMENTS.md`](EXPERIMENTS.md) | Experiment log: hypothesis (written before running), run ids, results, decision; every **[TEST-DAY ACCESS]** line. | Continuously |
| [`METRICS.md`](METRICS.md) | Exact definitions of R, FPR, episodes, true alarms, D, FA/h, P_ch, f, C, μ, M. | Phase 0, revised in D-017 |
| [`DATA_REPORT.md`](DATA_REPORT.md) | Phase 1 verification of CIC-DDoS2019: counts vs the paper (01-12 matches exactly), file sizes (do not match the paper's Table I), duplicates on 03-11, label spans vs flood phases, episodes. | Phase 1 (generated) |
| [`LIMITATIONS.md`](LIMITATIONS.md) | Limitations that cannot be removed, each with what was done to mitigate it and what remains (synthetic benign traffic, replay scaling, single machine, memory, in-sample RQ2 flood slice, …). | Continuously |
| [`METHOD_REVIEW.md`](METHOD_REVIEW.md) | Independent methodology review after the first round of results (3 blockers, 11 major issues) and how each was addressed. | Between phases 4 and 6 |
| [`CLAIMS_AUDIT.md`](CLAIMS_AUDIT.md) | Claim-by-claim audit of the paper against the cited PDFs and our results (142 claims: supported / partial / unsupported, with the rewording applied). Answers the professor's feedback. | Phase 7 |
| [`RESULTS_VERIFICATION.md`](RESULTS_VERIFICATION.md) | Check of every number in the paper against `results/`, with the mismatches found and fixed. | Phase 7 |
| [`STATUS.md`](STATUS.md) | Current phase, what works, what is missing, how to resume. | At every phase close |

## How to read them

- To understand **what the detector is and why**: `DECISIONS.md` from D-010 to D-019, then `METRICS.md`.
- To follow **the research as it happened**: `EXPERIMENTS.md` top to bottom (each entry: hypothesis →
  result → decision), with `METHOD_REVIEW.md` as the turning point.
- To judge **how far the results can be trusted**: `LIMITATIONS.md`, `CLAIMS_AUDIT.md`,
  `RESULTS_VERIFICATION.md`, and the threats-to-validity section of the paper.
