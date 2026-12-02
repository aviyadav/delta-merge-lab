# Delta Lake MERGE — A/B report

- Table: `s3a://delta-lab/warehouse/silver_events`
- Baseline state: 361 files, 9.9 GiB
- Batch: `s3a://delta-lab/warehouse/batches/march_1_7` — 308 rows, 195.4 KiB, event_date 2024-03-01 .. 2024-03-07
- BEFORE `ON target.id = source.id`
- AFTER  `ON target.id = source.id AND target.event_date BETWEEN DATE'2024-03-01' AND DATE'2024-03-07'`

| metric | BEFORE (id only) | AFTER (id + date range) |
|---|---:|---:|
| MERGE wall clock (s) | 15.15 | 5.65 |
| bounds computation (s) | not needed | 0.11 |
| end-to-end incl. prep (s) | 20.64 | 11.12 |
| target files BEFORE skipping | – | – |
| target files AFTER skipping | – | – |
| target bytes BEFORE skipping | – | – |
| target bytes AFTER skipping | – | – |
| scanTimeMs | 10,497 | 1,083 |
| rewriteTimeMs | 4,041 | 4,085 |
| executionTimeMs | 14,703 | 5,320 |
| rows updated | 280 | 280 |
| rows inserted | 28 | 28 |
| rows copied | 288,670 | 288,670 |
| files added / removed | 5 / 6 | 5 / 6 |
| Spark input bytes read (event log) | 279.7 MiB | 176.3 MiB |
| Spark tasks / stages | 362 / 33 | 261 / 33 |
| duplicate ids in sample | 0 | 0 |
| table version before → after | 33 → 34 | 31 → 32 |

**Merge-only speedup: 2.7×**  (end-to-end 1.9×)

## Physical layout (from Delta log AddFile stats)

```json
{
  "num_files": 360,
  "total_bytes": 10586039493,
  "avg_file_bytes": 29405665,
  "date_span_days_p50": 5.0,
  "date_span_days_max": 20,
  "window": {
    "start": "2024-03-01",
    "end": "2024-03-07",
    "files_overlapping": 5,
    "bytes_overlapping": 181928166
  }
}
```

## Caveats

- `event_date` must be immutable per id, otherwise the AFTER predicate can hide an existing row and insert a duplicate.
- The AFTER run pays one extra Spark action to compute the bounds; it is reported separately and included in end-to-end.
- Second run may benefit from OS page cache; reverse the order to check.
- Copy-on-write rewrite cost is identical in both runs; only the scan shrinks.
