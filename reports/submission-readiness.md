# Submission readiness and evidence handoff

## Scope of this update

Built on the reviewed `step2-3-probability` snapshot `66bd659`. Defaults preserve
its filtering, frequency splitting, probability formula and output representation.
The substantive new algorithm switch is optional: `--no-local-aggregation` turns
off both Hadoop combiners and Stripes Step 2's cross-record in-mapper table.
`--no-combiner` intentionally keeps its historical meaning, so the 13 Dec
measurements remain valid and are not relabeled as measurements of the new mode.

## Configuration matrix

| Mode | Steps 1/2 Hadoop combiners | Stripes Step 2 in-mapper aggregation |
| --- | --- | --- |
| default | on | on |
| `--no-combiner` | off | on |
| `--no-local-aggregation` | off | off |

Direct Step 2 calls use `-Duse.combiner=false` and
`-Duse.inmapper.combining=false` together for the final row. Without either
local mechanism, six valid Step 1 rows must emit 12 contributions. All modes
must produce the same r-table and probabilities.

## Local verification

```bash
mvn package
bash scripts/run-local.sh example
bash scripts/run-local.sh chain
```

The example checks known N/T values and P=1/12, along with the number of
mapper contributions when aggregation is disabled. The chain compares both
styles with both local mechanisms enabled and disabled. The source package
has no output data unless separately collected and verified.

## Collect the existing cloud evidence

Use the account/profile that can read `word-prediction-gefen-20261207`.
Do not send credentials. From PowerShell in the project directory:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/collect-evidence.ps1 -MetadataOnly
```

The script selects completed run directories whose original metadata matches
N=1,429,247,979 and 7,534,030 final rows. It writes the original counters and
success markers, a manifest with both S3 roots, and an observed cluster list.
The small attachment is `out/submission-evidence.metadata.zip`. This first pass
can be shared for counter review. It does not copy final data or prove equality.
If no matching run exists, it stops instead of substituting sample results.

After checking the selected roots, run without `-MetadataOnly` to back up both
final outputs (roughly 600 MB combined). Intermediate corpus data are excluded:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/collect-evidence.ps1
```

No EC2/EMR cluster is created or terminated. S3 read requests still use the
configured AWS account. If the lab token expired, renew it in the normal local
profile. If the bucket is inaccessible from Shilat's account, Gefen must run
this command using her existing account. Do not make the bucket public merely
to perform verification.

## Verify the files and export complete statistics

Python 3.9+ and its standard library are enough. In WSL, enter `wsl` from the
PowerShell project directory, then run:

```bash
python3 scripts/verify-results.py --evidence out/submission-evidence --expected-n 1429247979 --expected-records 7534030
```

Outputs under `out/submission-evidence/verification/`:

- `validation.json`: actual N/count hand-offs, original counter values, final
  SHA-256, counts, order, uniqueness and exact top-five observations.
- `verified-statistics.md`: all applicable mapper/reducer record, byte and
  key counters for Steps 1-4. Missing counters are labeled, not inferred.
- `verified-top-five.md`: the ten analysis prefixes at the actual output
  precision, for comparison with the rounded narrative report.

The checker uses bounded per-prefix state; it does not load millions of
trigrams or both output files in memory. A failed check returns a nonzero exit
code and writes a failed receipt, replacing any stale passing receipt.
`--metadata-only` is available for inspecting counters before large downloads;
it explicitly cannot produce a full-output validation receipt.

## Git review and final archive

1. Review the changes and put the accepted source in one clean Git snapshot.
   PRs #1-#6 formed a dependency chain; #2's sort is already included in #6.
   Retarget downstream PRs to main as their prerequisites are merged. Do not
   assume that merging into an intermediate branch updates main automatically.
2. Repeat the local checks after the final integration. Update PR #6's old
   description to refer to full-corpus runs, final reports and the current
   memory explanation, while preserving which measurements used a sample.
3. Copy the verified metric/top-five exports into the final reports if needed.
   Commit these report edits, rerun checks if code changed, and record the
   final commit. A ZIP name alone is not a version identifier.
4. Package from that clean snapshot:

   ```bash
   python3 scripts/package-submission.py --evidence out/submission-evidence
   ```

The default archive is `out/assignment2-submission.zip`. It includes sources,
reports, verified output, original counters and a manifest with the source
commit and per-file hashes. No JAR is required. A source-only archive is
explicitly labeled and does not claim to contain verified output.

## Items that remain externally dependent

- Original final cloud evidence and both final outputs must be read with the
  authorized AWS profile; the narrative report alone is not an independent check.
- New measurements with all local aggregation disabled do not exist yet. If
  that interpretation of the statistics requirement is needed, run the new
  mode on the same sample and record its counters separately. Existing runs
  are not retroactively changed by this source update.
- Check the recorded EMR states and confirm the relevant clusters terminated.
  The collector never stops unrelated work automatically.
- Each partner reviews the other's work and prepares for the frontal grading.
  Use [oral-defense.md](oral-defense.md); do not claim manual review happened
  merely because a script passed.
