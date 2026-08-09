#!/usr/bin/env python3

import json
import re
from pathlib import Path

from gpt_racing.config.schema import RatingConfig


def load_config_dict(path) -> dict:
    """Evaluate a jsonnet config file into a plain dict, without schema validation."""
    import _jsonnet

    path = Path(path)

    return json.loads(_jsonnet.evaluate_file(str(path)))


def load_config(path) -> RatingConfig:
    """Load and validate a jsonnet config file into a RatingConfig."""
    return RatingConfig(**load_config_dict(path))


def append_races_to_config(config_path: Path, new_races: list[dict]) -> None:
    """Insert new race entries before the closing ] of the races array in a jsonnet config."""
    text = config_path.read_text()
    match = re.search(r"\braces:\s*\[", text)
    if match is None:
        raise ValueError("Could not find 'races: [' in config")
    bracket_start = match.end() - 1  # position of '['
    depth = 0
    bracket_end = None
    for i, ch in enumerate(text[bracket_start:], bracket_start):
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                bracket_end = i
                break
    if bracket_end is None:
        raise ValueError("Could not find closing ] for races array")
    line_start = text.rfind("\n", 0, bracket_end) + 1
    closing_indent = text[line_start:bracket_end]  # whitespace before ']'
    entry_indent = closing_indent + "  "
    entries = "".join(
        f"{entry_indent}{{ subsession_id: {r['subsession_id']}, race_name: '{r['track_name']}' }},\n" for r in new_races
    )
    config_path.write_text(text[:line_start] + entries + text[line_start:])
