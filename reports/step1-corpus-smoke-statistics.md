# Step 1 bounded real-corpus validation

All four counting configurations successfully read the real assignment corpus
on EMR and produced identical (trigram, r0, r1) tuples after sorting. Each job
read exactly 1,000 source records, discarded 201 stop-word records, and emitted
799 mapper records. Aggregation produced 13 distinct trigrams, two distinct
prefixes, and N_TOTAL=3,690 in every configuration. The cluster reached
`TERMINATED` with reason `ALL_STEPS_COMPLETED`, according to the user's AWS CLI
output.

This run validates bounded SequenceFile/LZO reading and agreement between the
four Step 1 configurations. It covers the beginning of one input split and
must be labeled separately from whole-corpus statistics and probability results.

## Run context

- Date: 2026-12-02.
- Source commit: `17631d5` on `corpus-input-smoke` (built before committing;
  the commit contains the source used for this run).
- Cluster ID: `j-02101032SR2EM3M7OAJO`.
- Requested release/region: `emr-5.36.2`, `us-east-1`.
- Requested instances: one primary and one core, both `m4.large`.
- Four sequential steps; keep-alive and termination protection disabled.
- Input: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`.
  This is a single object of 122,328,606,063 bytes, not a directory.
- Inspected header: SequenceFile version 6, `LongWritable` keys, `Text` values,
  block compression with `com.hadoop.compression.lzo.LzoCodec`.
- Options: `--sample-records 1000 --sample-splits 1 --input-format sequence`.
  Every Step 1 job received both corresponding Hadoop properties.
- `split.seed=0`; one reducer per job.
- Counters confirm one launched map and one launched reduce per job.
- Output root: `s3://word-prediction-shilat-20261202/output/count-benchmark/c3b188a8-c5cb-4d7a-9df5-85ca514bf685/`.
- Log root: `s3://word-prediction-shilat-20261202/logs/c3b188a8-c5cb-4d7a-9df5-85ca514bf685/`.

## Validation performed

The supplied ZIP passed its integrity check and contains `_SUCCESS`,
`_N_TOTAL`, `_COUNTERS.tsv` and `part-r-00000` for all four configurations.
All success markers are present and empty. Each data file is 264 bytes.

Validation parsed complete output tuples, checked nonnegative counts and
unique trigram keys, sorted the tuples and compared every configuration.
The data are identical after sorting; pairs and stripes differ in raw line
order, which is allowed in Step 1. Each output has 13 trigrams and two prefixes.
The sum of r0 is 1,957, and the sum of r1 is 1,733; their sum of 3,690 matches
both `_N_TOTAL` and the Hadoop N counter in every job. Reducer output counters
agree with the number of data rows. No supplied shuffle-error counter is
nonzero, and every `FAILED_SHUFFLE` counter is zero.

Every job reports 1,000 input rows, 799 mapper outputs and 201 stop-word rows.
The malformed/non-positive filter counters are absent; with this implementation
they increment only on a discarded row, so validation normalizes their absence
to zero. The input accounting is 1,000 = 799 + 201.

The original 1,000 source values are not included in the archive. Unlike the
hand-written repository sample, this validation cannot independently reconstruct
source parsing, stop-word decisions or SHA-256 split assignments. Four-way
agreement and internal consistency do not alone prove those shared rules correct.

## Output tuples

Tokens and punctuation below are preserved literally from the output. The
prefix contains punctuation and quoted tokens, so this input prefix is unsuitable
for selecting the assignment's ten interesting word pairs.

| Trigram | r0 | r1 | Total |
| --- | ---: | ---: | ---: |
| `! ! Better` | 25 | 16 | 41 |
| `! ! y` | 183 | 174 | 357 |
| `"! "" Althea"` | 183 | 182 | 365 |
| `"! "" Amelia"` | 621 | 475 | 1096 |
| `"! "" Angrily"` | 229 | 212 | 441 |
| `"! "" Authors"` | 25 | 26 | 51 |
| `"! "" BOTH"` | 21 | 27 | 48 |
| `"! "" Birds"` | 51 | 70 | 121 |
| `"! "" Campbell"` | 384 | 369 | 753 |
| `"! "" Carrie's"` | 34 | 28 | 62 |
| `"! "" Chantal"` | 138 | 80 | 218 |
| `"! "" Countless"` | 43 | 36 | 79 |
| `"! "" DON"` | 20 | 38 | 58 |
| Total | 1,957 | 1,733 | 3,690 |

## Intermediate data counters

| Style | Combiner | Reducer input records | Shuffle bytes | Distinct intermediate keys | N_TOTAL |
| --- | --- | ---: | ---: | ---: | ---: |
| pairs | off | 799 | 2,974 | 13 | 3,690 |
| pairs | on | 13 | 267 | 13 | 3,690 |
| stripes | off | 799 | 3,067 | 2 | 3,690 |
| stripes | on | 2 | 253 | 2 | 3,690 |

The columns use `REDUCE_INPUT_RECORDS`, `REDUCE_SHUFFLE_BYTES`,
`REDUCE_INPUT_GROUPS` and `N_TOTAL`. With one reducer and full-key grouping,
pairs has 13 full-trigram keys and stripes has two prefix keys.

| Style | Combiner | MAP_OUTPUT_RECORDS | MAP_OUTPUT_BYTES | MAP_OUTPUT_MATERIALIZED_BYTES | COMBINE_INPUT_RECORDS | COMBINE_OUTPUT_RECORDS | Reported input bytes read |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| pairs | off | 799 | 13,460 | 2,974 | 0 | 0 | 312,730 |
| pairs | on | 799 | 13,460 | 267 | 799 | 13 | 321,784 |
| stripes | off | 799 | 19,053 | 3,067 | 0 | 0 | 313,840 |
| stripes | on | 799 | 19,053 | 253 | 799 | 2 | 313,840 |

The last column is `FileInputFormatCounter.BYTES_READ`; it agrees with
`S3_BYTES_READ` for each job. These values are task counters, not a measurement
of all HTTP/network traffic. Record limits do not promise a byte limit: the
standard SequenceFile reader can buffer compressed blocks beyond the records
returned to the mapper. Every job nevertheless returned exactly 1,000 records
from one map task, instead of processing the entire 122 GB object.

## Interpretation

- Pairs combining reduced reducer input records from 799 to 13 (98.37%) and
  shuffle bytes from 2,974 to 267 (91.02%).
- Stripes combining reduced reducer input records from 799 to two (99.75%) and
  shuffle bytes from 3,067 to 253 (91.75%).
- With combining enabled, stripes used 253 shuffle bytes versus 267 for pairs,
  a difference of 14 bytes (5.24%). Without combining, stripes used 3,067 bytes
  versus 2,974 for pairs. Representation overhead and aggregation both matter.
- Mapper output record counts stay at 799 with and without combining;
  `MAP_OUTPUT_RECORDS` is measured before combining.
- These savings describe this prefix only. Its 799 retained rows collapse to
  just 13 trigrams and two prefixes. One map, one reducer and one run per
  configuration do not establish scaling, runtime or cost advantages.

## Evidence and remaining work

Source archive: `corpus-smoke-results-c3b188a8.zip`.

Archive SHA-256:

```
eb008598ee8a030e766a42c576b2e6eaa75b143a7c38981b8dea74d2b75ab1ea
```

[step1-corpus-smoke-validation.json](step1-corpus-smoke-validation.json) records
the checks, hashes, canonical tuples and counters. Cluster termination evidence
comes from the user's CLI output, separately from the ZIP contents. Prior
hand-written sample results remain in [step1-emr-statistics.md](step1-emr-statistics.md).

The real SequenceFile/LZO input check is now complete for this bounded prefix.
Remaining work includes integrating and validating Steps 2-3 and final sorting
in the complete pipeline, the required full-corpus runs/statistics, and the
ten-pair/top-five prediction analysis. N_TOTAL=3,690 describes this filtered
prefix only and must not be used as N for a later larger corpus run.
