"""Pure stdlib parsing and Markdown report rendering for Locust load tests."""

import csv
import io


def _to_int(raw: str | None) -> int:
    if raw is None:
        return 0
    text = raw.strip()
    if not text or text == "N/A":
        return 0
    return int(float(text))


def _to_float(raw: str | None) -> float:
    if raw is None:
        return 0.0
    text = raw.strip()
    if not text or text == "N/A":
        return 0.0
    return float(text)


def _fmt_num(value: float | int) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, float):
        return f"{value:g}"
    return str(value)


def parse_acked_ids(text: str) -> list[str]:
    """Return non-empty stripped event ID lines in order."""
    return [line.strip() for line in text.splitlines() if line.strip()]


def parse_locust_stats(csv_text: str) -> dict[str, dict]:
    """Parse Locust's load_stats.csv into a mapping keyed by row Name."""
    stats: dict[str, dict] = {}
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        name = (row.get("Name") or "").strip()
        if not name:
            continue
        stats[name] = {
            "name": name,
            "requests": _to_int(row.get("Request Count")),
            "failures": _to_int(row.get("Failure Count")),
            "rps": _to_float(row.get("Requests/s")),
            "p50": _to_float(row.get("50%")),
            "p95": _to_float(row.get("95%")),
            "p99": _to_float(row.get("99%")),
        }
    return stats


def render_report(
    config: dict,
    stats: dict[str, dict],
    checks: list[dict],
    facts: dict,
) -> str:
    """Render a Markdown load test report from config, Locust stats, checks, and facts."""
    agg = stats.get("Aggregated", {})
    rps = float(agg.get("rps", 0.0))
    p95 = float(agg.get("p95", 0.0))
    p99 = float(agg.get("p99", 0.0))
    failures = int(agg.get("failures", 0))

    target_rps = config.get("target_rps", 0)
    duration = config.get("duration", 0)
    lost = facts.get("lost", 0)
    dup_effects = facts.get("duplicate_effects", 0)

    summary = (
        f"Sustained {rps:.1f} req/s (target {_fmt_num(target_rps)}) for "
        f"{_fmt_num(duration)}s: p95 {_fmt_num(p95)} ms, p99 {_fmt_num(p99)} ms, "
        f"{failures} failed, {lost} lost, {dup_effects} duplicate effects."
    )
    failed_ids = [check["id"] for check in checks if not check["passed"]]
    if failed_ids:
        headline = f"**FAILED ({', '.join(failed_ids)}):** {summary}"
    else:
        headline = f"**{summary}**"

    lines = [
        "# PaySentinel Load Test Report",
        "",
        headline,
        "",
        "## Configuration",
        "",
        "| Parameter | Value |",
        "| --- | --- |",
    ]
    for key, value in config.items():
        lines.append(f"| {key} | {value} |")

    lines.extend(
        [
            "",
            "## Latency",
            "",
            "| Request | Requests | Failures | RPS | p50 (ms) | p95 (ms) | p99 (ms) |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ]
    )
    for row_name in ("Aggregated", "webhook_new", "webhook_duplicate"):
        row = stats.get(row_name)
        if row is None:
            lines.append(f"| {row_name} | - | - | - | - | - | - |")
        else:
            lines.append(
                f"| {row['name']} | {row['requests']} | {row['failures']} "
                f"| {row['rps']:.1f} | {_fmt_num(row['p50'])} "
                f"| {_fmt_num(row['p95'])} | {_fmt_num(row['p99'])} |"
            )

    lines.extend(
        [
            "",
            "## Checks",
            "",
            "| ID | Check | Status | Detail |",
            "| --- | --- | --- | --- |",
        ]
    )
    for check in checks:
        status = "PASS" if check["passed"] else "FAIL"
        lines.append(
            f"| {check['id']} | {check['name']} | {status} | {check['detail']} |"
        )

    lines.extend(
        [
            "",
            "## Facts",
            "",
            "| Metric | Value |",
            "| --- | --- |",
        ]
    )
    for key, value in facts.items():
        lines.append(f"| {key} | {value} |")

    lines.append("")
    return "\n".join(lines)
