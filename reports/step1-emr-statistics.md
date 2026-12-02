# Step 1 EMR sample statistics

The four counting configurations completed on Amazon EMR and produced the
expected sample counts. Every run retained 43 trigram instances and wrote the
same five (trigram, r0, r1) tuples. The cluster subsequently reached
`TERMINATED` with reason `ALL_STEPS_COMPLETED`, as reported by the AWS CLI.

These are Step 1 smoke-test results on the small repository sample. They do
not establish whole-corpus performance or completion of the probability pipeline.

## Run context

- Date: 2026-12-02.
- Source commit: `53c5097` on `emr-count-benchmark`.
- Region/release: `us-east-1`, `emr-5.36.2` (Hadoop 2.10.1).
- Requested cluster: two `m4.large` instances, one primary and one core node;
  four sequential EMR steps, with keep-alive disabled.
- Cluster ID: `j-02293652H8465IET3UD0`.
- Input: `s3://word-prediction-shilat-20261202/input/sample-3gram.txt`, uploaded
  from the repository sample. Each job read 12 input rows and 380 input bytes.
- Input format: text. Split seed: `0`. Reducers: `1` in all configurations.
- Each job's counters confirm one launched map and one launched reduce task.
- Output root: `s3://word-prediction-shilat-20261202/output/count-benchmark/7528b5fb-34e9-43ce-833c-566c17fb3139/`.
- Log root: `s3://word-prediction-shilat-20261202/logs/7528b5fb-34e9-43ce-833c-566c17fb3139/`.

## Validated output

| Trigram | r0 | r1 | Total |
| --- | ---: | ---: | ---: |
| black coffee bitter | 2 | 4 | 6 |
| black coffee hot | 1 | 2 | 3 |
| black coffee strong | 0 | 24 | 24 |
| working table green | 7 | 0 | 7 |
| working table wooden | 0 | 3 | 3 |
| Total | 10 | 33 | 43 |

Validation checked the archive's ZIP integrity, all four `_SUCCESS` markers,
all four `_N_TOTAL` files, and the job counters. Data was compared as complete
(trigram, r0, r1) tuples after sorting, because Step 1 does not require a
particular output order. Every configuration had five distinct trigrams and
119 final text-output bytes. The same tuples were also reconstructed
independently from the repository sample, stop-word list, and documented
SHA-256 split rule. Output totals matched both N metadata and N counters.
All runs reported `FAILED_SHUFFLE=0` and no recorded shuffle errors in the
supplied files. Details and hashes are in [step1-emr-validation.json](step1-emr-validation.json).

## EMR counters

| Style | Combiner | Reducer input records | Shuffle bytes | Distinct intermediate keys | N_TOTAL |
| --- | --- | ---: | ---: | ---: | ---: |
| pairs | off | 10 | 152 | 5 | 43 |
| pairs | on | 5 | 119 | 5 | 43 |
| stripes | off | 10 | 163 | 2 | 43 |
| stripes | on | 2 | 120 | 2 | 43 |

The main columns use `REDUCE_INPUT_RECORDS`, `REDUCE_SHUFFLE_BYTES`,
`REDUCE_INPUT_GROUPS` and `N_TOTAL`. Here one reducer uses full-key grouping,
so input groups count the distinct intermediate keys. Pairs keys are whole
trigrams; stripes keys are the first two words. N counts instances, not rows
or distinct keys. `REDUCE_INPUT_RECORDS` reports records consumed by reducers;
it should not be relabeled as an exact mapper-side wire count in every possible
multi-map/merge configuration.

| Style | Combiner | MAP_OUTPUT_RECORDS | MAP_OUTPUT_BYTES | MAP_OUTPUT_MATERIALIZED_BYTES | COMBINE_INPUT_RECORDS | COMBINE_OUTPUT_RECORDS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| pairs | off | 10 | 236 | 152 | 0 | 0 |
| pairs | on | 10 | 236 | 119 | 10 | 5 |
| stripes | off | 10 | 306 | 163 | 0 | 0 |
| stripes | on | 10 | 306 | 120 | 10 | 2 |

Mapper record and byte counters are collected before combining. Materialized
map-output and shuffle byte values describe the intermediate representation,
not the final text-file size. The equality of 119 final-output bytes and 119
shuffle bytes in one run is coincidental: final-output size is unchanged in
all four runs, while shuffle size varies.

## Interpretation

- Pairs combining reduced reducer input records from 10 to 5 (50.0%) and
  shuffle bytes from 152 to 119 (21.7%).
- Stripes combining reduced reducer input records from 10 to 2 (80.0%) and
  shuffle bytes from 163 to 120 (26.4%).
- With combining enabled, pairs and stripes used 119 and 120 shuffle bytes
  respectively. Stripes consumed fewer records but had no byte advantage on
  this EMR sample: it used one additional byte.
- Without combining, stripes used 163 bytes versus 152 for pairs. The
  different record representation has a measurable overhead on this sample.
- Fewer records are not proof of faster execution or lower cost. This tiny
  input and one run per configuration do not support a throughput comparison.

## Comparison with local results

| Style | Combiner | Local reducer input records | EMR reducer input records | Local shuffle bytes | EMR shuffle bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| pairs | off | 10 | 10 | 262 | 152 |
| pairs | on | 5 | 5 | 135 | 119 |
| stripes | off | 10 | 10 | 332 | 163 |
| stripes | on | 2 | 2 | 109 | 120 |

The record counts and distinct-key counts agree with the [local report](step1-local-statistics.md).
Raw `MAP_OUTPUT_BYTES` also agree: 236 for pairs and 306 for stripes. The
materialized/shuffle bytes differ between environments. Shuffle compression,
codec and framing settings can affect this measurement; the exact settings
are not present in the supplied counter files, so this report does not assert
a particular codec or attribute the difference to compression alone. Record
actual job configuration before making a controlled local/cloud byte comparison.

## Evidence and remaining work

The source archive is `emr-count-results-7528b5fb.zip`, with SHA-256:

```
c864185d15502afc776ddc86910f0285d30ee023628e37e010a962d45addd48d
```

It contains `_SUCCESS`, `_N_TOTAL`, `_COUNTERS.tsv` and `part-r-00000` for each
of `pairs-without-combiner`, `pairs-with-combiner`, `stripes-without-combiner`
and `stripes-with-combiner`. Preserve it alongside the S3 run and logs. The
validation JSON records the canonical data hash and selected counters for
each run, and its archive hash ties the analysis to this attachment.

Remaining assignment work includes real SequenceFile/LZO corpus input testing,
integration and validation of Steps 2-3 and final sorting in the complete
pipeline, whole-corpus statistics for the relevant jobs, and the required
10-pair/top-5 prediction analysis. These sample measurements are not substitutes
for those deliverables.
