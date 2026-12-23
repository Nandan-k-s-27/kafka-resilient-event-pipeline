"""Dashboards, alerts and the runbook must agree with what the code really exports."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import yaml

from pipeline.metrics import PipelineMetrics

OPS = Path(__file__).resolve().parents[1] / "ops"
RULES = yaml.safe_load((OPS / "prometheus" / "alerts.yml").read_text(encoding="utf-8"))["groups"][0]["rules"]


def _exported() -> str:
    m = PipelineMetrics(sink="snowflake")
    m.record_batch(rows_in=4, inserted=2, updated=0, duplicates=1, late=0, dlq=0, skipped=1)
    for ms in (40, 1500, 999_999):
        m.record_latency(ms)
    m.record_watermark(0, datetime(2026, 1, 1, tzinfo=UTC))
    m.partition_lag = {0: 7}
    return m.export_prometheus_text()


def test_every_metric_in_use_is_exported() -> None:
    exported = set(re.findall(r"^(pipeline_\w+)", _exported(), re.M))
    dashboard = json.loads((OPS / "grafana" / "dashboards" / "pipeline.json").read_text(encoding="utf-8"))
    queries = [t["expr"] for p in dashboard["panels"] for t in p["targets"]] + [r["expr"] for r in RULES]
    used = {name for q in queries for name in re.findall(r"\bpipeline_\w+", q)} - {"pipeline_sinks"}
    assert used and used <= exported, used - exported


def test_every_alert_links_to_a_runbook_section() -> None:
    headings = re.findall(r"^#+ (.+)$", (OPS / "runbook.md").read_text(encoding="utf-8"), re.M)
    anchors = {re.sub(r"[^\w -]", "", h).strip().lower().replace(" ", "-") for h in headings}
    for rule in RULES:
        file, anchor = rule["annotations"]["runbook"].split("#")
        assert file == "ops/runbook.md"
        assert anchor in anchors, rule["alert"]


def test_histogram_is_cumulative_and_counts_the_slowest_event() -> None:
    buckets = [int(n) for n in re.findall(r"_bucket\{[^}]*\} (\d+)", _exported())]
    assert buckets == sorted(buckets)
    assert (buckets[0], buckets[-2], buckets[-1]) == (1, 2, 3)
    assert 'pipeline_events_total{sink="snowflake",outcome="skipped"} 1' in _exported()
