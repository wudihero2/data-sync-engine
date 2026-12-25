"""Verify deploy/monitoring/prometheus-rules.yaml and grafana-dashboard.json
only reference Prometheus metrics actually exported in crates/*/src/**/*.rs."""
from __future__ import annotations

import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
RULES_PATH = ROOT / "deploy" / "monitoring" / "prometheus-rules.yaml"
DASHBOARD_PATH = ROOT / "deploy" / "monitoring" / "grafana-dashboard.json"

TYPE_RE = re.compile(r"# TYPE (dse_[a-z0-9_]+)\s+(counter|gauge|histogram|summary)")
METRIC_REF_RE = re.compile(r"\b(dse_[a-z0-9_]+)\b")


def exported_metrics(root: Path = ROOT) -> dict[str, str]:
    """Collect every `# TYPE dse_* <kind>` metric registered in crates/*/src/**/*.rs."""
    found: dict[str, str] = {}
    for rs in sorted((root / "crates").glob("*/src/**/*.rs")):
        txt = rs.read_text(encoding="utf-8")
        for m in TYPE_RE.finditer(txt):
            found[m.group(1)] = m.group(2)
    return found


def valid_metric_series_names(metrics: dict[str, str]) -> set[str]:
    names = set(metrics.keys())
    for name, kind in metrics.items():
        if kind == "histogram":
            names.update({f"{name}_bucket", f"{name}_count", f"{name}_sum"})
        elif kind == "summary":
            names.update({f"{name}_count", f"{name}_sum"})
    return names


def parse_prometheus_rules(yaml_text: str) -> list[dict[str, str]]:
    """Lightweight stdlib parser for standard Prometheus rule YAML files."""
    rules: list[dict[str, str]] = []
    current: dict[str, str] | None = None
    for raw in yaml_text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m_alert = re.match(r"^-\s+alert:\s+(\S+)$", line)
        if m_alert:
            if current is not None:
                rules.append(current)
            current = {"alert": m_alert.group(1)}
            continue
        if current is None:
            continue
        for key in ("expr", "for", "severity", "dse_code", "summary", "description"):
            m = re.match(rf"^{key}:\s+(.+)$", line)
            if m:
                current[key] = m.group(1).strip().strip('"')
                break
    if current is not None:
        rules.append(current)
    return rules


class MonitoringMetricsConsistencyTest(unittest.TestCase):
    def test_prometheus_rules_structure_and_metric_names(self):
        self.assertTrue(RULES_PATH.is_file(), f"missing {RULES_PATH}")
        yaml_text = RULES_PATH.read_text(encoding="utf-8")
        self.assertIn("groups:", yaml_text)

        rules = parse_prometheus_rules(yaml_text)
        self.assertGreaterEqual(len(rules), 12)

        valid_series = valid_metric_series_names(exported_metrics())
        self.assertTrue(valid_series, "failed to discover any exported dse_* metrics")

        seen_alerts: set[str] = set()
        for r in rules:
            name = r["alert"]
            self.assertNotIn(name, seen_alerts, f"duplicate alert name {name}")
            seen_alerts.add(name)
            for req in ("expr", "severity", "summary", "description"):
                self.assertIn(req, r, f"alert {name} missing required field {req}")
            refs = set(METRIC_REF_RE.findall(r["expr"]))
            self.assertTrue(refs, f"alert {name} expr references no dse_* metric: {r['expr']}")
            unknown = sorted(refs - valid_series)
            self.assertEqual(
                unknown,
                [],
                f"alert {name} references unknown metric(s) {unknown}; exported={sorted(valid_series)}",
            )

    def test_grafana_dashboard_json_templating_and_metric_names(self):
        self.assertTrue(DASHBOARD_PATH.is_file(), f"missing {DASHBOARD_PATH}")
        dash = json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))

        # Templating variables for source_group and table must exist.
        var_names = {v["name"] for v in dash.get("templating", {}).get("list", [])}
        self.assertIn("source_group", var_names)
        self.assertIn("table", var_names)

        valid_series = valid_metric_series_names(exported_metrics())
        panels = dash.get("panels", [])
        self.assertGreaterEqual(len(panels), 7)

        all_exprs: list[tuple[str, str]] = []
        for p in panels:
            title = p.get("title", "<untitled>")
            for t in p.get("targets", []):
                expr = t.get("expr", "")
                self.assertTrue(expr, f"panel '{title}' has empty expr")
                all_exprs.append((f"panel:{title}", expr))
        for v in dash.get("templating", {}).get("list", []):
            defn = v.get("definition", "")
            if defn:
                all_exprs.append((f"var:{v['name']}", defn))

        for loc, expr in all_exprs:
            refs = set(METRIC_REF_RE.findall(expr))
            unknown = sorted(refs - valid_series)
            self.assertEqual(
                unknown,
                [],
                f"dashboard {loc} references unknown metric(s) {unknown} in `{expr}`",
            )

    def test_dse_ops_catalogue_lists_every_exported_metric(self):
        """`dse_ops::EXPORTED_METRICS` (the catalogue the Helm rule test checks against) must
        name exactly the metrics with a `# TYPE` line in the source."""
        src = (ROOT / "crates" / "dse-ops" / "src" / "catalogue.rs").read_text(encoding="utf-8")
        start = src.index("pub const EXPORTED_METRICS")
        block = src[start : src.index("];", start)]
        listed = set(re.findall(r'"(dse_[a-z0-9_]+)"', block))
        exported = set(exported_metrics())
        self.assertEqual(sorted(exported - listed), [], "exported but not in the catalogue")
        self.assertEqual(sorted(listed - exported), [], "in the catalogue but not exported")
        for name in ("dse_aimd_backoff_total", "dse_oom_paused", "dse_batch_size_current"):
            self.assertIn(name, exported)


# Names that docs mention only to say they do NOT exist (add here, with the doc that says so).
DOC_NONEXISTENT_METRICS: set[str] = set()
# A doc token counts as a metric reference when it has a metric-style suffix or a label selector;
# plain dse_* tokens are also table, crate and env names (dse_lease, dse_core, dse_it_*).
DOC_METRIC_SUFFIXES = ("_seconds", "_total", "_bytes", "_depth", "_holes", "_status", "_age_seconds")
DOC_METRIC_RE = re.compile(r"\b(dse_[a-z0-9_]+)(\{)?")


class DocsMetricNamesTest(unittest.TestCase):
    def test_docs_only_name_exported_metrics(self):
        valid = valid_metric_series_names(exported_metrics())
        self.assertTrue(valid)
        bad: list[str] = []
        for md in sorted((ROOT / "docs").glob("*.md")):  # docs/reviews/ quotes old names on purpose
            for lineno, line in enumerate(md.read_text(encoding="utf-8").splitlines(), 1):
                for m in DOC_METRIC_RE.finditer(line):
                    name, selector = m.group(1), m.group(2)
                    if not (selector or name.endswith(DOC_METRIC_SUFFIXES)):
                        continue
                    if name not in valid and name not in DOC_NONEXISTENT_METRICS:
                        bad.append(f"{md.name}:{lineno}: {name}")
        self.assertEqual(bad, [], "docs reference metrics that are not exported")

    def test_catalogue_exported_metrics_matches_rust_exporters(self):
        catalogue_rs = (ROOT / "crates" / "dse-ops" / "src" / "catalogue.rs").read_text(
            encoding="utf-8"
        )
        m = re.search(
            r"pub const EXPORTED_METRICS:\s*&\[&str\]\s*=\s*&\[(.*?)\];",
            catalogue_rs,
            re.DOTALL,
        )
        self.assertIsNotNone(m, "EXPORTED_METRICS not found in catalogue.rs")
        listed = set(re.findall(r'"(dse_[a-z0-9_]+)"', m.group(1)))
        exported = set(exported_metrics().keys())
        self.assertEqual(
            listed,
            exported,
            f"EXPORTED_METRICS drift: missing={sorted(exported - listed)}, extra={sorted(listed - exported)}",
        )

    def test_runbook_alert_codes_and_helm_alerts_match_catalogue(self):
        catalogue_rs = (ROOT / "crates" / "dse-ops" / "src" / "catalogue.rs").read_text(
            encoding="utf-8"
        )
        runbook = (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8")

        # Parse AlertKind -> code and AlertKind -> default_severity from catalogue.rs.
        code_pairs = re.findall(r"Self::(\w+)\s*=>\s*\"(DSE-\d{3})\"", catalogue_rs)
        self.assertGreaterEqual(len(code_pairs), 16)
        sev_block = re.search(
            r"pub const fn default_severity\(self\) -> AlertSeverity \{(.*?)\n    \}",
            catalogue_rs,
            re.DOTALL,
        )
        self.assertIsNotNone(sev_block, "default_severity not found in catalogue.rs")
        kind_to_sev: dict[str, str] = {}
        for arm in re.finditer(
            r"(Self::[\w\s|:]+)=>\s*AlertSeverity::(Info|Warning|Critical)",
            sev_block.group(1),
        ):
            sev = arm.group(2).lower()
            for k in re.findall(r"Self::(\w+)", arm.group(1)):
                kind_to_sev[k] = sev
        expected_codes = {code: kind_to_sev[kind] for kind, code in code_pairs}

        # Parse Section 3 table in docs/runbook.md: | `DSE-NNN` | `severity` | ...
        doc_codes = dict(
            re.findall(
                r"^\|\s*`(DSE-\d{3})`\s*\|\s*`(info|warning|critical)`\s*\|",
                runbook,
                re.MULTILINE,
            )
        )
        self.assertEqual(
            doc_codes,
            expected_codes,
            "docs/runbook.md Section 3 alert codes or severities differ from catalogue.rs",
        )

        # Every PROMETHEUS_ALERTS entry must be documented in docs/runbook.md Section 3.1.
        prom_block = re.search(
            r"pub const PROMETHEUS_ALERTS:\s*&\[PrometheusAlert\]\s*=\s*&\[(.*?)\n\];",
            catalogue_rs,
            re.DOTALL,
        )
        self.assertIsNotNone(prom_block, "PROMETHEUS_ALERTS not found in catalogue.rs")
        prom_names = re.findall(r'name:\s*"(Dse\w+)"', prom_block.group(1))
        sec_31 = runbook.split("### 3.1", 1)[1].split("### 3.2", 1)[0]
        missing_31 = [n for n in prom_names if f"`{n}`" not in sec_31]
        self.assertEqual(
            missing_31,
            [],
            f"docs/runbook.md Section 3.1 missing PROMETHEUS_ALERTS: {missing_31}",
        )


if __name__ == "__main__":
    unittest.main()
