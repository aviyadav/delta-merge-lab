#!/usr/bin/env python3
"""Compare the two runs. No Spark needed. Writes results/REPORT.md."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from dmlab import config as C, s3io, metrics   # noqa: E402


def g(d, k, default=None):
    v = (d or {}).get(k, default)
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def fmt(v, kind="raw"):
    if v is None:
        return "–"
    if kind == "bytes":
        return C.human(v)
    if kind == "sec":
        return f"{v:,.2f}"
    return f"{v:,}" if isinstance(v, int) else str(v)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before", default=None)
    ap.add_argument("--after", default=None)
    ap.add_argument("--with-file-stats", action="store_true")
    a = ap.parse_args()

    B = json.loads(Path(a.before).read_text()) if a.before else metrics.load_result("merge_before")
    A = json.loads(Path(a.after).read_text()) if a.after else metrics.load_result("merge_after")
    if not B or not A:
        raise SystemExit("missing results: run 05_merge_before.py and 06_merge_after.py first")
    batch = json.loads((C.RESULTS / "batch_meta.json").read_text()) \
        if (C.RESULTS / "batch_meta.json").exists() else {}

    bmet, amet = B["operation_metrics"], A["operation_metrics"]
    bt, at = B["timings"]["merge_execute_s"], A["timings"]["merge_execute_s"]
    b_e2e = bt + B["timings"].get("prepare_s", 0)
    a_e2e = at + A["timings"].get("prepare_s", 0) + A["timings"].get("bounds_compute_s", 0)

    rows = [
        ("MERGE wall clock (s)", fmt(bt, "sec"), fmt(at, "sec")),
        ("bounds computation (s)", "not needed", fmt(A["timings"].get("bounds_compute_s"), "sec")),
        ("end-to-end incl. prep (s)", fmt(b_e2e, "sec"), fmt(a_e2e, "sec")),
        ("target files BEFORE skipping", fmt(g(bmet, "numTargetFilesBeforeSkipping")),
                                        fmt(g(amet, "numTargetFilesBeforeSkipping"))),
        ("target files AFTER skipping", fmt(g(bmet, "numTargetFilesAfterSkipping")),
                                       fmt(g(amet, "numTargetFilesAfterSkipping"))),
        ("target bytes BEFORE skipping", fmt(g(bmet, "numTargetBytesBeforeSkipping"), "bytes"),
                                        fmt(g(amet, "numTargetBytesBeforeSkipping"), "bytes")),
        ("target bytes AFTER skipping", fmt(g(bmet, "numTargetBytesAfterSkipping"), "bytes"),
                                       fmt(g(amet, "numTargetBytesAfterSkipping"), "bytes")),
        ("scanTimeMs", fmt(g(bmet, "scanTimeMs")), fmt(g(amet, "scanTimeMs"))),
        ("rewriteTimeMs", fmt(g(bmet, "rewriteTimeMs")), fmt(g(amet, "rewriteTimeMs"))),
        ("executionTimeMs", fmt(g(bmet, "executionTimeMs")), fmt(g(amet, "executionTimeMs"))),
        ("rows updated", fmt(g(bmet, "numTargetRowsUpdated")), fmt(g(amet, "numTargetRowsUpdated"))),
        ("rows inserted", fmt(g(bmet, "numTargetRowsInserted")), fmt(g(amet, "numTargetRowsInserted"))),
        ("rows copied", fmt(g(bmet, "numTargetRowsCopied")), fmt(g(amet, "numTargetRowsCopied"))),
        ("files added / removed", f"{g(bmet,'numTargetFilesAdded')} / {g(bmet,'numTargetFilesRemoved')}",
                                  f"{g(amet,'numTargetFilesAdded')} / {g(amet,'numTargetFilesRemoved')}"),
        ("Spark input bytes read (event log)", fmt(B["spark_io"]["input_bytes_read"], "bytes"),
                                              fmt(A["spark_io"]["input_bytes_read"], "bytes")),
        ("Spark tasks / stages", f"{B['spark_io']['tasks']} / {B['spark_io']['stages']}",
                                 f"{A['spark_io']['tasks']} / {A['spark_io']['stages']}"),
        ("duplicate ids in sample", fmt((B.get("verify") or {}).get("duplicate_ids")),
                                    fmt((A.get("verify") or {}).get("duplicate_ids"))),
        ("table version before → after", f"{B['version_before']} → {B['version_after']}",
                                        f"{A['version_before']} → {A['version_after']}"),
    ]

    lines = []
    lines.append("# Delta Lake MERGE — A/B report\n")
    lines.append(f"- Table: `{B['table_path']}`")
    lines.append(f"- Baseline state: {B['num_files_before']:,} files, "
                 f"{C.human(B['size_bytes_before'])}")
    lines.append(f"- Batch: `{B['batch_path']}` — {B['source_rows']:,} rows, "
                 f"{C.human(batch.get('bytes', 0))}, "
                 f"event_date {batch.get('min_event_date')} .. {batch.get('max_event_date')}")
    lines.append(f"- BEFORE `ON {B['merge_condition']}`")
    lines.append(f"- AFTER  `ON {A['merge_condition']}`\n")
    lines.append("| metric | BEFORE (id only) | AFTER (id + date range) |")
    lines.append("|---|---:|---:|")
    for k, v1, v2 in rows:
        lines.append(f"| {k} | {v1} | {v2} |")

    speedup = bt / at if at else float("inf")
    lines.append(f"\n**Merge-only speedup: {speedup:.1f}×**  "
                 f"(end-to-end {b_e2e / a_e2e:.1f}×)")
    bf, af = g(bmet, "numTargetFilesAfterSkipping"), g(amet, "numTargetFilesAfterSkipping")
    if bf and af:
        lines.append(f"**Files examined: {bf:,} → {af:,} "
                     f"({100 * (1 - af / bf):.1f}% skipped)**")
    bb, ab = g(bmet, "numTargetBytesAfterSkipping"), g(amet, "numTargetBytesAfterSkipping")
    if bb and ab:
        lines.append(f"**Target bytes in scan: {C.human(bb)} → {C.human(ab)} "
                     f"({100 * ab / bb:.2f}% of the table)**")

    if a.with_file_stats:
        fs = s3io.summarize_files(s3io.active_files(B["table_path"]),
                                 window=(batch.get("min_event_date"), batch.get("max_event_date")))
        lines.append("\n## Physical layout (from Delta log AddFile stats)\n")
        lines.append("```json\n" + json.dumps(fs, indent=2) + "\n```")

    lines.append("\n## Caveats\n")
    lines.append("- `event_date` must be immutable per id, otherwise the AFTER predicate can "
                 "hide an existing row and insert a duplicate.")
    lines.append("- The AFTER run pays one extra Spark action to compute the bounds; it is "
                 "reported separately and included in end-to-end.")
    lines.append("- Second run may benefit from OS page cache; reverse the order to check.")
    lines.append("- Copy-on-write rewrite cost is identical in both runs; only the scan shrinks.")

    out = C.RESULTS / "REPORT.md"
    text = "\n".join(lines) + "\n"
    out.write_text(text)
    print(text)
    print(f"[report] {out}")


if __name__ == "__main__":
    main()
