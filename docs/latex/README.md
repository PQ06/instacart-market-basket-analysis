# Report build and presentation export

The report manuscript is edited in Markdown and exported to LaTeX. TikZ figures are editable LaTeX and the charts are vector PDFs regenerated from retained numerical receipts. The report build starts no Docker, Spark, Kafka or Kubernetes services.

## Deliverables

- [Editable PowerPoint deck](../../output/presentation.pptx) with a speaker note on each slide.
- [Audience deck](../../output/pdf/presentation.pdf) exported from PowerPoint as slides only.
- [Printed report](../../output/pdf/report.pdf): full explanation, definitions, experiment controls, limitations and optimization ledger.
- [Report LaTeX](report.tex) is generated from [ReportFlow.md](../ReportFlow.md). The earlier [Beamer source](presentation.tex) and [PresentationFlow.md](../PresentationFlow.md) remain available for reference.

## Content division

| Medium | Its job | What goes elsewhere |
|---|---|---|
| Slides | Explain the problem and major choices with examples, charts and diagrams | Full feature dictionary and optimization ledger belong in the report |
| Speech | Explain why a choice follows, interpret figures and connect ideas | Do not read visible slide text verbatim |
| Demo | Test a stated before/after proposition on observable state | Source details and lengthy setup remain in the runbook/report |
| Report | Stand alone in print with exact logic, scope, equations and limitations | It need not copy every demo action as a narrative |

Edit the presentation and its notes in PowerPoint. To refresh the audience copy, export the deck to `output/pdf/presentation.pdf` with the publishing option set to Slides. The [plain-text rehearsal guide](../PresentationScript.md) follows the published slide order.

## Rebuild the report

Install Python with `matplotlib`, Pandoc, and a TeX distribution providing `pdflatex`, TikZ, Latin Modern and the usual Pandoc LaTeX packages. The analysis script additionally uses the repository's NumPy, PyArrow and PyYAML dependencies. Pipeline/runtime dependencies are unchanged.

From the repository root:

```sh
python scripts/docs/build_documents.py
```

If Pandoc is not on PATH, pass `--pandoc /path/to/pandoc` or set `PANDOC`. The script generates charts, exports LaTeX, runs BibTeX and compiles the report with three LaTeX passes for the table of contents and cross-references. It uses retained receipts, so the full dataset is not required for the build.

To explicitly refresh the descriptive dataset figures from the six existing cleaned Parquet files:

```sh
python scripts/docs/profile_dataset.py
python scripts/docs/build_documents.py
```

This is an offline profile of all prior interactions, not a distributed performance benchmark. It validates order-product uniqueness and prior basket counts, then retains input hashes, the analysis hash and compact aggregate distributions in `docs/assets/dataset-profile.json`. The bounded uniqueness scan requires facts ordered by order ID and fails explicitly if that condition is absent. No source files are changed and no dataset download is attempted.

The build reads the October batch and C8B receipts as historical evidence. Do not relabel those measurements as the latest source or Kubernetes runtime. The original receipts remain untouched. Institutional/team front matter can be updated before submission. Preserve the distinction between team-reported Kubernetes acceptance and quantitative retained measurements. The report develops the methods, experiments and eleven engineering lessons, followed by feature definitions, principal parameters and detailed engineering choices. The proposal remains a marked historical reference.
