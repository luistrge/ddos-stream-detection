# `paper/` — the papers

| Path | Content |
|---|---|
| `entrega2/` | Entrega 2 (state of the art), as graded. **Read-only** (a hook blocks edits); the final paper starts from it. |
| `final/paper_final.tex` / `.pdf` | Final paper, English, IEEEtran conference format (17 pages). |
| `final/paper_final_es.tex` / `.pdf` | Faithful Spanish translation (18 pages); same figures and tables. |
| `final/parts/` | English sections: `front.tex` (abstract, introduction, problem), `dataset.tex`, `related.tex`, `discussion.tex` (gaps and evaluation practices), `design.tex`, `evaluation.tex` (setup, RQ1–RQ3, threats), `conclusion.tex`, `bib.tex`. `*_e2.tex` are the Entrega 2 versions kept for comparison. |
| `final/parts_es/` | The same sections in Spanish. |
| `final/tables/` | LaTeX tables **generated** by `make figures` (`src/ddos/figures.py`) and `python -m ddos.rq2`; never edited by hand. |
| `final/figures/` | Figures (PDF) **generated** by `make figures`, except the TikZ diagrams (Figs. 1, 3, 4, 5), which are drawn in the `.tex` files. |

## Building

```bash
make figures      # regenerate figures and tables from results/
make paper        # English  → paper/final/paper_final.pdf   (pdfLaTeX via latexmk)
make paper-es     # Spanish  → paper/final/paper_final_es.pdf
make clean-aux    # remove LaTeX auxiliary files
```

The layout was checked page by page with pdfLaTeX (`latexmk -pdf`). Float placement is tuned in the
preamble (`\topfraction`, `\dbltopfraction`, counters, `dblfloatfix`) and a `\FloatBarrier` (package
`placeins`) before the Conclusion keeps every figure and table of the evaluation before it; the large
two-column floats of RQ2/RQ3 are defined slightly earlier in the source so that they appear next to the
text that cites them.

## What changed from Entrega 2

- The design, evaluation and conclusion sections are new; the introduction and problem formulation now
  make the processing cost C explicit in the objective (eq. 2).
- The related work adds the literature-selection method and the exclusion reasons (professor's feedback),
  and every generalization was audited against the cited PDFs (`docs/CLAIMS_AUDIT.md`).
- Dataset facts were corrected with what we measured: the file sizes of Table I, and the "attacks lasting
  hours" (the labels span hours, but the floods last about 28 and 9 minutes).
