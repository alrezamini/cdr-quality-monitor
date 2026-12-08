# این فایل نتیجهٔ بررسی را به JSON، خلاصه و نمودار قابل مشاهده تبدیل می‌کند.
"""این فایل نتیجهٔ بررسی را به JSON، خلاصه و نمودار قابل مشاهده تبدیل می‌کند."""

import json
import os
from collections import Counter
from pathlib import Path
from tempfile import NamedTemporaryFile
from xml.sax.saxutils import escape

from .temporal import MICROS_PER_SECOND


# متن را ابتدا در فایل موقت می‌نویسد و بعد در مسیر نهایی قرار می‌دهد.
def write_text(path, content):
    """متن را ابتدا در فایل موقت می‌نویسد و بعد در مسیر نهایی قرار می‌دهد.

    Args:
        path: مسیر فایل خروجی.
        content: متن UTF-8 که باید ذخیره شود.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(content)
            output.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


# خروجی‌های همان ورودی را می‌نویسد و برای DEV نمودار می‌سازد.
def write_reports(destination, result):
    """خروجی‌های همان ورودی را می‌نویسد و برای DEV نمودار می‌سازد.

    Args:
        destination: پوشهٔ مقصد گزارش‌ها.
        result: دادهٔ ساخت‌یافتهٔ گزارش.
    """
    tag = result["dataset"]
    write_text(destination / f"{tag}.json", json.dumps(result, indent=2, sort_keys=True, allow_nan=False) + "\n")
    write_text(destination / f"{tag}-summary.md", markdown_summary(result))
    if tag == "dev":
        distribution = result["distribution"]
        temporal = result["event_time"]["before_dedup"]
        histogram = temporal["histogram"]
        highest = max((item["delay_microseconds"] for item in histogram), default=0)
        step = max(1, (highest // MICROS_PER_SECOND + 29) // 30)
        frequencies = Counter()
        for item in histogram:
            frequencies[item["delay_microseconds"] // (step * MICROS_PER_SECOND)] += item["records"]
        groups = [
            (f"{index * step}", frequencies[index])
            for index in range(max(frequencies, default=-1) + 1)
        ]
        write_text(
            destination / "charts" / "disorder-histogram.svg",
            bar_chart("DEV event-time disorder in file order", f"Delay band start in seconds · band width {step} s", groups),
        )
        write_text(
            destination / "charts" / "cell-distribution.svg",
            bar_chart("DEV accepted CDR per cell", "Inventory cell ID suffix (CELL####)", [(cell.removeprefix("CELL"), count)
                      for cell, count in distribution["records_per_cell"].items()]),
        )


# جدول‌ها و خلاصهٔ قابل خواندن گزارش را می‌سازد.
def markdown_summary(result):
    """جدول‌ها و خلاصهٔ قابل خواندن گزارش را می‌سازد.

    Args:
        result: دادهٔ ساخت‌یافتهٔ گزارش.

    Returns:
        متن خلاصهٔ Markdown.
    """
    tag = result["dataset"]
    data = result["input"]
    quality = result["counts"]
    distribution = result["distribution"]
    coverage = distribution["window_coverage"]
    timing = result["performance"]
    lines = [
        f"# {tag.upper()} offline CDR profiling",
        "",
        f"Input: `{data['file']}` | {data['file_bytes']:,} input bytes | {data['uncompressed_bytes']:,} decompressed bytes.",
        "",
        f"Verified {len(result['integrity']['sha256'])} SHA-256 entries in the DEV manifest.",
        "",
        "| Input | Accepted | Exact duplicates | Conflicts | Rejected |",
        "|---:|---:|---:|---:|---:|",
        f"| {data['records']:,} | {quality['accepted']:,} | {quality['exact_duplicate']:,} | {quality['conflict']:,} | {quality['rejected']:,} |",
        "",
        "Validation reasons are counted per reason. Status counts are exclusive.",
        "",
    ]
    if "line_details" in result:
        lines.extend(["| Fixture line | Status | Reasons |", "|---:|---|---|"])
        for entry in result["line_details"]:
            lines.append(f"| {entry['line']} | {entry['status']} | {', '.join(entry['reasons']) or '—'} |")

    lines.extend(["", "## Accepted records and window coverage", ""])
    lines.append(f"UTC minute range: `{coverage['first_minute_utc']}` to `{coverage['last_minute_utc']}`.")
    lines.append(
        f"Observed minutes: {coverage['observed_minutes']}/{coverage['minutes_in_range']}. "
        f"Empty minutes: {coverage['empty_minutes']}. "
        f"Missing cell-minutes: {coverage['missing_cell_minutes']}/{coverage['possible_cell_minutes']}."
    )
    lines.append("Outcomes: " + ", ".join(f"{key} {count:,}" for key, count in distribution["outcomes"].items()) + ".")
    skew = distribution["skew"]
    ratio = skew["maximum_to_mean_cell_ratio"]
    if ratio is not None:
        lines.append(f"Maximum-to-mean cell ratio: {ratio:.3f}.")
        lines.append("Top cells: " + ", ".join(f"`{cell}` ({count:,})" for cell, count in skew["top_cells"][:5]) + ".")

    lines.extend(["", "## Event-time disorder", "",
                  "| Population | Records | P50 | P90 | P95 | P99 | P99.9 | Max | Mean |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|---:|"])
    for population, temporal in result["event_time"].items():
        stats = temporal["disorder_seconds"]
        numbers = (*stats["percentiles"].values(), stats["max"], stats["mean"])
        formatted = " | ".join("—" if number is None else f"{number:.3f}" for number in numbers)
        lines.append(f"| {population} | {stats['count']:,} | {formatted} |")
    lines.extend(["", "Delays are in seconds. Percentiles use nearest rank.", "",
                  "## File-order Watermark coverage", "",
                  "| Basis | Seconds | Valid input above threshold | Accepted above threshold |",
                  "|---|---:|---:|---:|"])
    for entry in result["watermark_candidates"]:
        before, after = entry["before_dedup"], entry["after_dedup"]
        lines.append(
            f"| {entry['basis']} | {entry['seconds']:g} | {before['above']:,}/{before['records']:,} | "
            f"{after['above']:,}/{after['records']:,} |"
        )
    lines.extend([
        "", "Coverage measures file order. Spark drop counts require a replay experiment.",
        "", "## Measured performance", "",
        f"Wall time {timing['wall_seconds']:.4f} s, CPU time {timing['cpu_seconds']:.4f} s, "
        f"throughput {timing['records_per_second']:,.0f} records/s.",
        f"Peak traced Python allocation {timing['peak_python_traced_bytes']:,} bytes in a separate pass.",
        "", f"[Full JSON report]({tag}.json)",
    ])
    if tag == "dev":
        lines.extend(["", "[Disorder histogram](charts/disorder-histogram.svg) · [Cell distribution](charts/cell-distribution.svg)"])
    return "\n".join(lines) + "\n"


# مقادیر گروه‌ها را به نمودار میله‌ای SVG تبدیل می‌کند.
def bar_chart(title, axis_label, groups):
    """مقادیر گروه‌ها را به نمودار میله‌ای SVG تبدیل می‌کند.

    Args:
        title: عنوان نمودار.
        axis_label: برچسب محور افقی.
        groups: زوج‌های برچسب و تعداد برای میله‌های نمودار.

    Returns:
        متن نمودار در قالب SVG.
    """
    width, height = 1000, 420
    left, top, bottom, right = 74, 66, 341, 972
    span = right - left
    bar_step = span / max(1, len(groups))
    largest = max((count for _, count in groups), default=0)
    unit = max(1, (largest + 3) // 4)
    maximum = unit * 4
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-labelledby="title description">',
        f'<title id="title">{escape(title)}</title>',
        f'<desc id="description">{escape(axis_label)}. Bar height shows number of records.</desc>',
        '<rect width="100%" height="100%" fill="#fff"/>',
        '<g font-family="system-ui, sans-serif" fill="#192c40">',
        f'<text x="{left}" y="35" font-size="24" font-weight="650">{escape(title)}</text>',
    ]
    for count in range(0, maximum + 1, unit):
        y = bottom - (bottom - top) * count / maximum
        svg.extend([
            f'<path d="M {left} {y:.2f} H {right}" stroke="#cdd8e4"/>',
            f'<text x="{left - 10}" y="{y + 4:.2f}" text-anchor="end" font-size="13">{count:,}</text>',
        ])
    for index, (label, count) in enumerate(groups):
        center = left + (index + 0.5) * bar_step
        bar_width = bar_step * 0.76
        bar_height = (bottom - top) * count / maximum
        svg.extend([
            f'<rect x="{center - bar_width / 2:.2f}" y="{bottom - bar_height:.2f}" width="{bar_width:.2f}" height="{bar_height:.2f}" fill="#185887">',
            f'<title>{escape(label)}: {count:,} records</title></rect>',
            f'<text x="{center:.2f}" y="{bottom + 21}" text-anchor="middle" font-size="12">{escape(label)}</text>',
        ])
    svg.extend([
        f'<text x="{(left + right) / 2}" y="402" text-anchor="middle" font-size="15">{escape(axis_label)}</text>',
        f'<text x="{left}" y="58" font-size="13">Records</text>',
        '</g></svg>',
    ])
    return "\n".join(svg) + "\n"
