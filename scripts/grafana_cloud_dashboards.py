#!/usr/bin/env python3
"""Rewrite the provisioned dashboards for import into Grafana Cloud.

The dashboards in grafana/dashboards reference the datasource UIDs created by
grafana/provisioning/datasources (``prometheus`` and ``tempo``).  Grafana Cloud
generates its own UIDs per stack, so importing the files unchanged produces
panels bound to datasources that do not exist.

This rewrites only datasource references, leaving panel queries, metric names,
and dashboard UIDs untouched, so the Cloud dashboards stay identical to the
ones the local Compose stack provisions.

Usage:
    python scripts/grafana_cloud_dashboards.py \\
      --prometheus-uid grafanacloud-<stack>-prom \\
      --tempo-uid grafanacloud-<stack>-traces
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


def _remap(node: Any, mapping: dict[str, str]) -> Any:
    """Replace local datasource UIDs anywhere they appear in a dashboard tree.

    Grafana stores datasource references in two shapes: an object with ``type``
    and ``uid``, and a bare ``datasourceUid`` string used by exemplar and
    trace-correlation settings.  Both are rewritten; every other key, including
    the dashboard's own ``uid``, is copied through unchanged.
    """
    if isinstance(node, dict):
        result: dict[str, Any] = {}
        for key, value in node.items():
            is_reference = (key == "uid" and "type" in node) or key == "datasourceUid"
            if is_reference and isinstance(value, str):
                result[key] = mapping.get(value, value)
            else:
                result[key] = _remap(value, mapping)
        return result
    if isinstance(node, list):
        return [_remap(item, mapping) for item in node]
    return node


def _convert(source: Path, destination: Path, mapping: dict[str, str]) -> None:
    dashboard = json.loads(source.read_text())
    converted = _remap(dashboard, mapping)
    if isinstance(converted, dict):
        # A stale numeric id collides with existing dashboards on import; the
        # string uid is what keeps updates idempotent.
        converted.pop("id", None)
    destination.write_text(json.dumps(converted, indent=2) + "\n")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--prometheus-uid",
        required=True,
        help=(
            "Prometheus datasource UID, usually grafanacloud-prom. Read it from the "
            "URL at Connections > Data sources > (your Prometheus source); guessing "
            "it makes every panel render 'No data'."
        ),
    )
    parser.add_argument(
        "--tempo-uid",
        help="Grafana Cloud Tempo datasource UID; only needed once a panel queries traces",
    )
    parser.add_argument(
        "--source",
        type=Path,
        default=Path("grafana/dashboards"),
        help="Directory holding the provisioned dashboard JSON",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("build/grafana-cloud"),
        help="Directory to write import-ready dashboards into",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()
    if not args.source.is_dir():
        print(f"No dashboard directory at {args.source}")
        return 1

    dashboards = sorted(args.source.glob("*.json"))
    if not dashboards:
        print(f"No dashboards found in {args.source}")
        return 1

    mapping = {"prometheus": args.prometheus_uid, "tempo": args.tempo_uid}
    args.output.mkdir(parents=True, exist_ok=True)
    for dashboard in dashboards:
        destination = args.output / dashboard.name
        _convert(dashboard, destination, mapping)
        print(f"  {dashboard} -> {destination}")

    print(f"\nImport these at Dashboards > New > Import ({len(dashboards)} files).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
