#!/usr/bin/env python3
"""Writes computed pipeline outputs to disk as CSV + rendered HTML."""

import shutil
from pathlib import Path

from gpt_racing import rendering
from gpt_racing.config import RenderConfig


def _render_and_write_table(gt, path):
    with open(path, "w") as f:
        if isinstance(gt, str):
            f.write(gt)
        else:
            f.write(gt.as_raw_html())


def prepare_output_dir(out_path, _overwrite: bool = False) -> bool:
    """Ensure out_path is safe to (re)write into.

    Returns False if out_path exists and isn't a previously-written output directory
    (identified by a `.sentinel` file), unless `_overwrite` is set.
    """
    out_path = Path(out_path)
    sentinel = out_path / ".sentinel"
    if out_path.is_dir():
        if sentinel.is_file() or _overwrite:
            shutil.rmtree(out_path)
        else:
            print(
                f"Path exists, and is not an output dir: {out_path}\nPlease manually remove this dir or select a new one"
            )
            return False
    return True


def write_pipeline_outputs(out: dict, out_path, render_config: RenderConfig) -> None:
    """Write computed pipeline outputs (CSV + rendered HTML) to out_path.

    Call `prepare_output_dir(out_path)` first and bail out if it returns False.
    """
    out_path = Path(out_path)
    out_path.mkdir(parents=True)
    (out_path / ".sentinel").touch()

    csv_out_path = out_path / "csv"
    csv_out_path.mkdir(parents=True, exist_ok=True)
    for key, tables in out.items():
        for i, table in enumerate(tables):
            table.write_csv(csv_out_path / f"{key}_race_{i + 1}.csv", float_precision=4)

    pdf_out_path = out_path / "pdf"
    pdf_out_path.mkdir(parents=True, exist_ok=True)
    for i, table in enumerate(out["standings"]):
        for label, html in rendering.standings_htmls(table, render_config):
            suffix = f"_{label.lower()}" if label else ""
            _render_and_write_table(gt=html, path=pdf_out_path / f"standings_race_{i + 1}{suffix}.html")

    for i, table in enumerate(out["race_results"]):
        for label, html in rendering.race_result_htmls(table, render_config):
            suffix = f"_{label.lower()}" if label else ""
            _render_and_write_table(gt=html, path=pdf_out_path / f"results_race_{i + 1}{suffix}.html")

    for i, table in enumerate(out["ELO"]):
        for label, html in rendering.ratings_htmls(table, render_config):
            suffix = f"_{label.lower()}" if label else ""
            _render_and_write_table(gt=html, path=pdf_out_path / f"elo_race_{i + 1}{suffix}.html")
