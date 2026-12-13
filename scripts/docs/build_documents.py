"""Build the report and Beamer deck from Markdown and retained evidence.

Requires Pandoc, pdflatex, and matplotlib. No pipeline services are started.
"""

from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shutil
import subprocess

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
FIGURES = DOCS / "latex" / "figures"
OUTPUT = ROOT / "output" / "pdf"
NAVY = "#183149"
TEAL = "#087E8B"
ORANGE = "#BD591C"
SLATE = "#8C9BA7"
GOLD = "#C28B2A"

AUX_SUFFIXES = (".aux", ".bbl", ".blg", ".lof", ".log", ".lot", ".nav", ".out", ".snm", ".toc", ".vrb")


def _save(fig: plt.Figure, filename: str) -> None:
    fig.savefig(FIGURES / filename, bbox_inches="tight", metadata={"CreationDate": None, "ModDate": None})
    plt.close(fig)


def charts() -> None:
    receipt = json.loads((DOCS / "assets/current-hardening-2026-10-03.json").read_text())
    live = json.loads((DOCS / "assets/live-cluster-receipt.json").read_text())
    profile = json.loads((DOCS / "assets/dataset-profile.json").read_text())
    evaluation = json.loads((DOCS / "assets/evaluation.json").read_text())

    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 14,
        "text.color": NAVY,
        "axes.labelcolor": NAVY,
        "xtick.color": NAVY,
        "ytick.color": NAVY,
        "pdf.fonttype": 42,
    })

    # 0. Project overview: Instacart basket composition + expected Top-20 signal blend
    reord_pct = profile["reorder_fraction"] * 100.0
    new_pct = 100.0 - reord_pct
    fig, axes = plt.subplots(1, 2, figsize=(11.2, 3.35))

    axes[0].barh([1, 0], [reord_pct, new_pct], height=0.50, color=[NAVY, TEAL])
    axes[0].set_yticks([1, 0], ["Repeat staples\n(personal history)", "New-to-user items\n(ALS + graph)"])
    axes[0].set(title="Instacart basket composition", xlabel="Share of 32.43M prior items (%)", xlim=(0, 76))
    axes[0].text(reord_pct + 1.5, 1, f"{reord_pct:.1f}%", va="center", fontsize=13, fontweight="bold", color=NAVY)
    axes[0].text(new_pct + 1.5, 0, f"{new_pct:.1f}%", va="center", fontsize=13, fontweight="bold", color=TEAL)

    axes[1].barh([1], [50], height=0.46, color=NAVY, label="Personal (50%)")
    axes[1].barh([1], [20], left=[50], height=0.46, color=TEAL, label="Graph (20%)")
    axes[1].barh([1], [30], left=[70], height=0.46, color=ORANGE, label="Live trends (30% / 100%)")
    axes[1].barh([0], [100], height=0.46, color=ORANGE)
    axes[1].set_yticks([1, 0], ["Returning shopper\n(has history)", "New shopper\n(cold start)"])
    axes[1].set(title="Expected Top-20 recommendation blend", xlabel="Signal weight (%)", xlim=(0, 105))
    axes[1].text(25, 1, "50%", ha="center", va="center", fontsize=12, fontweight="bold", color="white")
    axes[1].text(60, 1, "20%", ha="center", va="center", fontsize=12, fontweight="bold", color="white")
    axes[1].text(85, 1, "30%", ha="center", va="center", fontsize=12, fontweight="bold", color="white")
    axes[1].text(50, 0, "100% live store trends", ha="center", va="center", fontsize=12, fontweight="bold", color="white")
    axes[1].legend(frameon=False, loc="upper center", bbox_to_anchor=(0.48, -0.24), ncol=3, fontsize=11)

    for ax in axes:
        ax.title.set_fontsize(13.5)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=8)
        ax.grid(axis="x", alpha=0.15)
        ax.set_axisbelow(True)
    fig.tight_layout(pad=1.1, w_pad=2.4)
    _save(fig, "project-overview.pdf")

    # 1. Live Iceberg 1.12.0 physical execution benchmarks (Join + Selective Scan)
    join = live["iceberg_benchmarks"]["join"]
    prun = live["iceberg_benchmarks"]["pruning"]
    fig, axes = plt.subplots(1, 2, figsize=(11.2, 3.8))
    join_vals = [join["sort_merge_seconds"], join["broadcast_seconds"]]
    axes[0].barh([1, 0], join_vals, height=0.52, color=[NAVY, TEAL])
    axes[0].set_yticks([1, 0], ["Sort-Merge\n(292.2 MB shuffle)", "Broadcast-Hash\n(6.1 KB shuffle)"])
    axes[0].set(title="Join on 32.43M prior lines", xlabel="Median elapsed time (s)", xlim=(0, 22.0))
    axes[0].text(join_vals[0] + 0.4, 1, f"{join_vals[0]:.2f} s\n(433 MB spill)", va="center", fontsize=12)
    axes[0].text(join_vals[1] + 0.4, 0, f"{join_vals[1]:.2f} s\n(7.10x faster, 0 B spill)",
                 va="center", fontsize=12, color=TEAL, fontweight="bold")

    scan_vals = [prun["full_scan_seconds"], prun["date_filter_seconds"], prun["partition_filter_seconds"]]
    axes[1].barh([2, 1, 0], scan_vals, height=0.55, color=[SLATE, TEAL, ORANGE])
    axes[1].set_yticks([2, 1, 0], ["Full table scan\n(67 tasks)", "Date expression\n(3 tasks)", "Partition predicate\n(3 tasks)"])
    axes[1].set(title="Iceberg 1.12.0 7-day selective scan", xlabel="Median elapsed time (s)", xlim=(0, 2.55))
    axes[1].text(scan_vals[0] + 0.05, 2, f"{scan_vals[0]:.3f} s (141.9 MB)", va="center", fontsize=12)
    axes[1].text(scan_vals[1] + 0.05, 1, f"{scan_vals[1]:.3f} s (1.31 MB)", va="center", fontsize=12, color=TEAL, fontweight="bold")
    axes[1].text(scan_vals[2] + 0.05, 0, f"{scan_vals[2]:.3f} s (1.31 MB, 108.6x less I/O)",
                 va="center", fontsize=12, color=ORANGE, fontweight="bold")
    for ax in axes:
        ax.title.set_fontsize(13.5)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=8)
        ax.grid(axis="x", alpha=0.15)
        ax.set_axisbelow(True)
    fig.tight_layout(pad=1.2, w_pad=2.4)
    _save(fig, "iceberg-benchmarks.pdf")

    # 2. Historical cold plain-Parquet cache amortization (Appendix C reference)
    values = receipt["benchmarks"]
    uses = list(range(1, 7))
    uncached = values["uncached_median_seconds"]
    build = values["cache_materialization_median_seconds"]
    reuse = values["cached_reuse_median_seconds"]
    fig, ax = plt.subplots(figsize=(10, 3.85))
    ax.plot(uses, [n * uncached for n in uses], "-", color=NAVY, linewidth=2.2, label="Recompute each result")
    ax.plot(uses, [build + (n - 1) * reuse for n in uses], "-", color=TEAL, linewidth=2.2, label="Build once, then reuse")
    breakeven_y = build + reuse
    ax.axvline(2, linestyle=":", color=ORANGE, linewidth=1.4, alpha=0.8)
    ax.scatter([2], [breakeven_y], color=ORANGE, s=70, zorder=4)
    ax.annotate("Break-even: 2 uses", xy=(2, breakeven_y), xytext=(2.5, 4.6),
                arrowprops={"arrowstyle": "-", "color": ORANGE}, color=ORANGE, fontsize=13.5, fontweight="bold")
    ax.set(title="Historical cold plain-Parquet cache amortization (Oct 2026 baseline)",
           xlabel="Number of identical uses", ylabel="Modeled total time (s)",
           xticks=uses, ylim=(0, 14))
    ax.title.set_fontsize(13)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.15)
    ax.legend(frameon=False, loc="upper left", fontsize=13)
    fig.tight_layout(pad=1.1)
    _save(fig, "cache.pdf")

    # 3. Product concentration curve
    concentration = profile["product_concentration"]
    x = [row["catalog_percent"] for row in concentration]
    y = [row["purchase_percent"] for row in concentration]
    fig, ax = plt.subplots(figsize=(10, 3.85))
    ax.plot(x, y, color=TEAL, linewidth=2.5)
    ax.plot([0, 100], [0, 100], linestyle="--", color="#9ca8b0", label="Equal purchases per product")
    ax.scatter([1, 10], [y[1], y[10]], color=ORANGE, s=65, zorder=4)
    ax.annotate(f"Top 1%: {y[1]:.1f}% of purchases", xy=(1, y[1]), xytext=(16, 54),
                arrowprops={"arrowstyle": "-", "color": ORANGE}, color=NAVY, fontsize=14, fontweight="bold")
    ax.annotate(f"Top 10%: {y[10]:.1f}%", xy=(10, y[10]), xytext=(28, 76),
                arrowprops={"arrowstyle": "-", "color": ORANGE}, color=NAVY, fontsize=14, fontweight="bold")
    ax.set(xlabel="Catalog products included, ranked by purchase count (%)",
           ylabel="Cumulative prior purchases (%)", xlim=(0, 100), ylim=(0, 102))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(alpha=0.15)
    ax.legend(frameon=False, loc="lower right", fontsize=13.5)
    fig.tight_layout(pad=1.1)
    _save(fig, "product-concentration.pdf")

    # 4. Quadratic basket pair expansion
    groups = profile["basket_groups"]
    gx = list(range(len(groups)))
    row_share = [g["item_rows"] / profile["prior_rows"] * 100 for g in groups]
    pair_share = [g["pair_occurrences"] / profile["pair_occurrences_before_edge_aggregation"] * 100 for g in groups]
    pair_colors = [TEAL] * (len(groups) - 2) + [ORANGE, ORANGE]
    fig, ax = plt.subplots(figsize=(10, 3.85))
    ax.bar([v - 0.19 for v in gx], row_share, width=0.36, color=NAVY, label="Item-row share")
    ax.bar([v + 0.19 for v in gx], pair_share, width=0.36, color=pair_colors, label="Pair-occurrence share (orange: >20 items)")
    ax.annotate("Baskets >20 items:\n9.4% orders \u2192 47.7% pairs", xy=(3.19, pair_share[-2]), xytext=(2.55, 49.0),
                arrowprops={"arrowstyle": "->", "color": ORANGE, "lw": 1.6}, color=ORANGE, fontsize=12.5, fontweight="bold")
    ax.set(xticks=gx, xticklabels=[g["basket_size"] for g in groups],
           xlabel="Distinct products in a prior basket", ylabel="Share of total (%)", ylim=(0, 59))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.15)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, loc="upper left", fontsize=13)
    fig.tight_layout(pad=1.1)
    _save(fig, "basket-expansion.pdf")

    # 5. Recency decay worked example (Appendix A)
    fig, ax = plt.subplots(figsize=(10, 3.1))
    histories = [("A: 3 older orders", [2, 5, 9], NAVY), ("B: 2 recent orders", [9, 10], TEAL)]
    maximum = 1 + 2 ** (-1 / 5)
    for y_pos, (label, orders, color) in zip([1, 0], histories, strict=True):
        weights = [2 ** (-(10 - order) / 5) for order in orders]
        ax.hlines(y_pos, 1, 10, color="#c8d2da", linewidth=1.4)
        ax.scatter(orders, [y_pos] * len(orders), s=[300 * w for w in weights], color=color, zorder=3)
        ax.text(10.4, y_pos, f"Raw {sum(weights):.3f}\nNorm {sum(weights) / maximum:.3f}",
                va="center", fontsize=12.5)
    ax.set(yticks=[1, 0], yticklabels=[row[0] for row in histories], xticks=list(range(1, 11)),
           xlim=(0.5, 12.6), ylim=(-0.65, 1.65), xlabel="Observed order number (latest order = 10)")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="y", length=0, pad=10)
    fig.tight_layout(pad=1.1)
    _save(fig, "recency.pdf")

    # 6. Dual-horizon streaming burst contrast
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.15), sharex=True, sharey=True)
    patterns = [
        ("Recent burst", [-115 + j * 8 for j in range(10)] + [-28 + j * 2.5 for j in range(10)], 10),
        ("Dispersed demand", [-118 + j * 4.8 for j in range(18)] + [-20, -5], 2),
    ]
    for ax, (label, events, short) in zip(axes, patterns, strict=True):
        ax.axvspan(-30, 0, color=TEAL, alpha=0.12)
        ax.eventplot(events, lineoffsets=0.62, linelengths=0.27, linewidths=2, colors=TEAL)
        velocity = short * 4 / 21 * math.log1p(short)
        ax.text(0.5, 0.16, f"Long count = 20; short count = {short}\nRaw velocity = {velocity:.3f}",
                transform=ax.transAxes, ha="center", fontsize=12.5)
        ax.set(title=label, xlim=(-120, 0), ylim=(0, 1), yticks=[], xticks=[-120, -90, -60, -30, 0])
        ax.spines[["top", "right", "left"]].set_visible(False)
    fig.supxlabel("Event time relative to window end (seconds); shaded area is the latest 30 seconds", fontsize=12.5)
    fig.tight_layout(pad=1.1)
    _save(fig, "demand-patterns.pdf")

    # 7. Updated 4-model subgroup evaluation (including Stage-2 Ranker on Reordered)
    metrics_all = evaluation["cohorts"]["all_official_train_users"]["metrics"]
    sub = evaluation["history_subgroups"]
    ranker = live["ranker_evaluation"]["unified_logreg"]
    models = ["global_popularity", "als", "personal_frequency"]

    reord_labels = ["Popularity", "ALS", "Personal freq.", "Stage-2 ranker"]
    reord_vals = [sub["reordered"]["metrics"][m]["10"]["ndcg_at_k"] for m in models] + [ranker["reordered_ndcg_10"]]
    new_labels = ["Popularity\n(10 SKUs)", "ALS\n(2,264 SKUs)", "Personal freq."]
    new_vals = [sub["new_to_user"]["metrics"][m]["10"]["ndcg_at_k"] for m in models]

    fig, axes = plt.subplots(1, 2, figsize=(11.0, 3.85))
    axes[0].barh([3, 2, 1, 0], reord_vals, color=[SLATE, NAVY, TEAL, ORANGE], height=0.56)
    axes[0].set(title="Reordered items (122.6K users)", xlabel="NDCG@10", xlim=(0, 0.67))
    axes[0].set_yticks([3, 2, 1, 0], reord_labels)
    for y_pos, val in zip([3, 2, 1, 0], reord_vals, strict=True):
        axes[0].text(val + 0.012, y_pos, f"{val:.3f}", va="center", fontsize=12.5,
                     color=ORANGE if y_pos == 0 else NAVY, fontweight="bold" if y_pos == 0 else "normal")

    axes[1].barh([2, 1, 0], new_vals, color=[SLATE, ORANGE, TEAL], height=0.52)
    axes[1].set(title="New-to-user items (107.0K users)", xlabel="NDCG@10", xlim=(0, 0.039))
    axes[1].set_yticks([2, 1, 0], new_labels)
    for y_pos, val in zip([2, 1, 0], new_vals, strict=True):
        axes[1].text(val + 0.0008, y_pos, f"{val:.4f}", va="center", fontsize=12.5,
                     color=ORANGE if y_pos == 1 else NAVY, fontweight="bold" if y_pos == 1 else "normal")
    axes[1].annotate("Matches popularity NDCG\nwith 226x broader reach", xy=(new_vals[1], 1), xytext=(0.0145, 0.12),
                     arrowprops={"arrowstyle": "->", "color": ORANGE, "lw": 1.6},
                     color=ORANGE, fontsize=11.5, fontweight="bold")
    for ax in axes:
        ax.title.set_fontsize(13.5)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=8)
        ax.grid(axis="x", alpha=0.15)
        ax.set_axisbelow(True)
    fig.tight_layout(pad=1.2, w_pad=2.5)
    _save(fig, "subgroups.pdf")

    # 8. 4-Model overall NDCG@10 + 5-Arm offline hybrid weight sensitivity
    overall_labels = ["Popularity\n(10 SKUs)", "ALS\n(2,382 SKUs)", "Personal freq.\n(34,881 SKUs)", "Stage-2 ranker\n(32,800 SKUs)"]
    overall_vals = [metrics_all[m]["10"]["ndcg_at_k"] for m in models] + [ranker["all_ndcg_10"]]
    ablation = live["ranker_evaluation"]["ablation_sweep_proxy_historical_popularity"]
    ab_labels = [f"{row['arm'].replace('_', ' ')}\n({row['weights']})" for row in ablation]
    ab_vals = [row["ndcg_10"] for row in ablation]

    fig, axes = plt.subplots(1, 2, figsize=(11.2, 4.05))
    axes[0].barh([3, 2, 1, 0], overall_vals, color=[SLATE, NAVY, TEAL, ORANGE], height=0.56)
    axes[0].set(title="Overall next-basket quality (131.2K users)", xlabel="NDCG@10", xlim=(0, 0.56))
    axes[0].set_yticks([3, 2, 1, 0], overall_labels)
    for y_pos, val in zip([3, 2, 1, 0], overall_vals, strict=True):
        suffix = " (+9.1%)" if y_pos == 0 else ""
        axes[0].text(val + 0.01, y_pos, f"{val:.3f}{suffix}", va="center", fontsize=12,
                     color=ORANGE if y_pos == 0 else NAVY, fontweight="bold" if y_pos == 0 else "normal")

    ab_y = list(reversed(range(len(ab_vals))))
    ab_colors = [ORANGE, TEAL, NAVY, SLATE, SLATE]
    axes[1].barh(ab_y, ab_vals, color=ab_colors, height=0.58)
    axes[1].set(title="5-arm weight sweep (historical popularity proxy)", xlabel="NDCG@10", xlim=(0, 0.52))
    axes[1].set_yticks(ab_y, ab_labels)
    for y_pos, val in zip(ab_y, ab_vals, strict=True):
        axes[1].text(val + 0.01, y_pos, f"{val:.3f}", va="center", fontsize=12)
    for ax in axes:
        ax.title.set_fontsize(13)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(axis="y", length=0, pad=8)
        ax.grid(axis="x", alpha=0.15)
        ax.set_axisbelow(True)
    fig.tight_layout(pad=1.2, w_pad=2.4)
    _save(fig, "model-ablation.pdf")

    # 9. Normalized Stage-2 10-feature weights (Appendix A)
    fw = live["ranker_evaluation"]["feature_weights"]
    fam_color = {"User-item": NAVY, "User prior": TEAL, "Item prior": SLATE, "Graph": ORANGE, "Collaborative": GOLD}
    fy = list(reversed(range(len(fw))))
    fig, ax = plt.subplots(figsize=(10.2, 3.65))
    ax.barh(fy, [row["weight"] for row in fw], color=[fam_color[row["family"]] for row in fw], height=0.62)
    ax.set_yticks(fy, [row["feature"] for row in fw])
    ax.set(xlabel="Normalized |coefficient| share in Stage-2 logistic ranker", xlim=(0, 0.285))
    for y_pos, row in zip(fy, fw, strict=True):
        ax.text(row["weight"] + 0.005, y_pos, f"{row['weight']:.3f} ({row['family']})", va="center", fontsize=11.5)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(axis="y", length=0, pad=8)
    ax.grid(axis="x", alpha=0.15)
    ax.set_axisbelow(True)
    fig.tight_layout(pad=1.1)
    _save(fig, "feature-weights.pdf")


def run(command: list[str]) -> None:
    print("Running:", " ".join(command), flush=True)
    subprocess.run(command, cwd=DOCS, check=True)


def convert(pandoc: str, source: str, target: str, *, slides: bool = False) -> None:
    command = [pandoc, source, "--standalone", "--eol=lf",
               "--from=markdown+raw_tex+fenced_divs+tex_math_single_backslash",
               "--output", target]
    if slides:
        command += ["--to=beamer", "--slide-level=2", "--include-in-header=latex/slides-header.tex"]
    else:
        command += ["--to=latex", "--number-sections",
                    "--natbib", "--bibliography=latex/references.bib", "-V", "biblio-style=unsrtnat",
                    "-V", "natbiboptions=numbers,sort&compress", "-V", "documentclass=article",
                    "-V", "papersize=a4", "-V", "fontsize=11pt", "-V", "geometry:margin=25mm",
                    "--include-in-header=latex/report-header.tex",
                    "--include-before-body=latex/frontmatter.tex"]
    run(command)


def cleanup_aux() -> None:
    for path in OUTPUT.iterdir():
        if path.is_file() and path.suffix in AUX_SUFFIXES:
            path.unlink()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pandoc", default=os.environ.get("PANDOC") or shutil.which("pandoc"),
                        help="Pandoc executable path, if not on PATH")
    args = parser.parse_args()
    if not args.pandoc:
        parser.error("Pandoc is required; pass --pandoc PATH or set PANDOC")
    if not shutil.which("pdflatex"):
        parser.error("A working pdflatex installation is required")
    FIGURES.mkdir(parents=True, exist_ok=True)
    OUTPUT.mkdir(parents=True, exist_ok=True)
    charts()
    convert(args.pandoc, "ReportFlow.md", "latex/report.tex")
    convert(args.pandoc, "PresentationFlow.md", "latex/presentation.tex", slides=True)
    for name in ["report", "presentation"]:
        run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error",
             "-file-line-error", "-output-directory=../output/pdf", f"latex/{name}.tex"])
        if name == "report":
            run(["bibtex", "../output/pdf/report"])
        for _ in range(2):
            run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error",
                 "-file-line-error", "-output-directory=../output/pdf", f"latex/{name}.tex"])
    cleanup_aux()
    print("Built PDF artifacts in", OUTPUT)


if __name__ == "__main__":
    main()
