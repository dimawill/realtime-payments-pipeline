"""Inline results.json into a single self-contained HTML file (no network, no build step)."""

from __future__ import annotations

import json
from pathlib import Path

DEFAULT_REPO_URL = "https://github.com/dimawill/realtime-payments-pipeline"
_PLACEHOLDER = "/*__RESULTS__*/null"


def build(results_path: Path, out_path: Path, repo_url: str = DEFAULT_REPO_URL) -> None:
    template = (Path(__file__).parent / "dashboard_template.html").read_text(encoding="utf-8")
    if _PLACEHOLDER not in template:
        raise RuntimeError("dashboard template is missing its results placeholder")
    data = json.loads(results_path.read_text(encoding="utf-8"))
    # "</" would let embedded text close the script tag early.
    payload = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    html = template.replace(_PLACEHOLDER, payload).replace("__REPO_URL__", repo_url)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(html, encoding="utf-8")
