# Run results

What each EMR run produced and how long it took. The counter comparison of pairs and stripes (the statistics
asked for by the assignment) and the word-pair analysis are in
[statistics-and-analysis.md](statistics-and-analysis.md).

Runs, newest first:

| Run | Date | Input | Style | Stop-word rule |
|---|---|---|---|---|
| Full corpus | 13 Dec 2026 | 1,823 splits | pairs and stripes | list + punctuation tokens (**final**) |
| 20 splits, local aggregation on and off | 13-14 Dec 2026 | 20 of 1,823 splits (about 1.1%) | pairs and stripes (5 runs) | list + punctuation tokens (final) |
| Full corpus | 12 Dec 2026 | 1,823 splits | pairs | list only (old rule) |
| 20 splits | 8 Dec 2026 | 20 of 1,823 splits (about 1.1%) | pairs and stripes | list only (old rule) |
| Tiny | 7-8 Dec 2026 | first 1,000 records of one split | pairs and stripes | list only (old rule) |

All runs: EMR emr-5.36.2, `m4.large`, combiner on, S3 corpus
`s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`.

## Full corpus, 13 Dec 2026 (final runs)

Cluster: 1 master + 8 core nodes (`--instance-count 9`), 16 reducers (`--reducers 16`). Stop words = the list **plus**
every token without a letter or digit (`.`, `;`, `(`, ...).

**Step times** (EMR console, one run per style, so differences of a few minutes may be noise):

| Step | Pairs | Stripes |
|---|---|---|
| 1 count (1,823 map tasks) | 1 h 47 min | 1 h 58 min |
| 2 r table | 1 min 14 s | 2 min 0 s |
| 3 probability | 1 min 50 s | 1 min 8 s |
| 4 sort | 2 min 6 s | 1 min 56 s |
| total | about 1 h 52 min | about 2 h 3 min |

Step 1 reads the whole corpus and dominates. Steps 2-4 work on the 7.5 million distinct trigrams that Step 1 leaves
and finish in a couple of minutes each; most of that is fixed job startup. Stripes is slower in Step 1 (bigger map
output, see the statistics report) and faster in Step 3, which is map-only.

**Results (identical in both styles):**

- Step 1 read 12,368,376,963 records: 10,203,014,599 (82.5%) contained stop words (including punctuation tokens),
  1,868,195,127 (15.1%) were dropped as malformed (see below), 297,167,237 (2.4%) were kept. After the combiner
  this is **7,541,053 distinct trigrams**, and `N_TOTAL = 1,429,247,979`.
- Step 2: the r table has **12,722 rows** (the largest `r` is 1,943,530).
- Step 3: **7,534,030 probabilities**; 7,023 trigrams (**0.09%**) skipped as 0/0. The probabilities lie between 2.1e-8
  and 8.5e-5 and sum to 0.84 (all printed in scientific notation). One trigram (`2009 Cengage Learning`) has
  P = 0.0: no other trigram has its `r` in the other part, so `T01 + T10 = 0`.
- Step 4: 7,534,030 lines in 16 range-partitioned part files (307 MB): prefixes ascending, probability descending
  inside a prefix.
- **The stripes output is byte-identical to pairs:** the MD5 of all part files concatenated matches, and so do the
  Step 2 table, `N_TOTAL` and every counter of the filtering. Only the part-file boundaries differ, because the range
  partitioner picks them from a sample.

## Full corpus, 12 Dec 2026 (pairs, old stop-word rule) and the effect of the punctuation rule

Same cluster and input as above. The first run kept punctuation tokens as words; 78% of its 34.8 million distinct
trigrams contained one. Step times: 2 h 2 min, 1 min 28 s, 1 min 52 s, 3 min 22 s (total about 2 h 9 min).

| | 12 Dec (old rule) | 13 Dec (new rule) |
|---|---|---|
| Lines with stop words | 8,870,966,562 (71.7%) | 10,203,014,599 (82.5%) |
| Lines kept | 1,629,215,274 (13.2%) | 297,167,237 (2.4%) |
| Distinct trigrams | 34,818,404 | 7,541,053 |
| `N_TOTAL` | 13,418,288,682 | 1,429,247,979 |
| r-table rows (largest `r`) | 49,244 (90,720,283) | 12,722 (1,943,530) |
| Skipped 0/0 | 25,161 (0.07%) | 7,023 (0.09%) |
| Probabilities written | 34,793,243 | 7,534,030 |
| Probability range | 1.3e-9 to 6.7e-5 | 2.1e-8 to 8.5e-5 |
| Sum of P | 0.70 | 0.84 |
| Final output | 1.3 GB | 307 MB |
| Step 1 / total time | 2 h 2 min / about 2 h 9 min | 1 h 47 min / about 1 h 52 min |

## 20 splits, 13-14 Dec 2026, with and without local aggregation (final stop-word rule)

Five runs for the statistics report (`--sample-splits 20 --sample-records 1000000000`, 1 master + 4 core nodes,
8 reducers): pairs and stripes, each with the combiner on and with `--no-combiner` (13 Dec), and stripes with
`--no-local-aggregation`, which also turns off the in-mapper aggregation of Step 2 (14 Dec). The counters and their
discussion are in [statistics-and-analysis.md](statistics-and-analysis.md), Part 1b.

- **Identical results in all five runs** (same MD5 of the concatenated final output): `N_TOTAL = 16,765,010`,
  87,936 distinct trigrams, 86,833 probabilities, 1,103 trigrams (1.3%) skipped as 0/0, 2,083 rows in the r table.
- On this sample 109,112,410 input lines had stop words (including punctuation) and 22,157,897 were malformed.
- Step times (pairs no combiner / pairs / stripes no combiner / stripes / stripes no local aggregation): total about
  6:30 / 6:15 / 5:50 / 6:55 / 5:40. At this size start-up dominates, so local aggregation makes no visible
  difference in time.

## Malformed input lines

`NgramLine.parse` drops a line when it has fewer than 3 tab-separated columns, when its first column is not exactly
3 words, or when the year or count is not a number. On the full corpus 15.1% of the lines were dropped.
`dsp.tools.MalformedSampler` (run on EMR over 5 evenly spaced splits, 300,000 records each) found that **all** of
them fail the word-count test and none of the other two. They are entries with a **single word** (35%, for example
`"! `) or **two words** (65%, for example `"! Alleluia `) in the first column, i.e. a blank third (and sometimes
second) token, so they are not trigrams of three words and are dropped on purpose. In that sample they were 8.0% of
the lines, between 3% and 13% by split. EMR did not upload the map tasks' stderr to S3 here, so the tool prints to
the step's stdout.

## 20 splits, 8 Dec 2026 (about 1.1% of the corpus; old stop-word rule)

Input: 20 evenly spaced splits of the real corpus (`--sample-splits 20 --sample-records 1000000000`), i.e. 20 of its
1,823 splits. Cluster: 1 master + 4 core nodes (`--instance-count 5`), 8 reducers (`--reducers 8`), combiner on, all
four steps, pairs and stripes.

**Pipeline results (identical in both styles):**

- Step 1 read 134,713,872 records: 93,339,631 (69.3%) contained stop words, 22,157,897 (16.4%) were malformed,
  19,216,344 (14.3%) were kept. After the combiner this is 412,721 distinct trigrams; `N_TOTAL = 150,639,231`.
- Step 2 table: only 6,406 rows (the largest `r` is 1,246,209).
- Step 3 wrote 409,420 probabilities and skipped 3,301 trigrams as 0/0 (**0.8%**). The probabilities lie between
  2.0e-7 and 2.3e-4 and sum to 0.56 over this sample.
- Step 4: 409,420 lines in 8 range-partitioned part files, globally ordered by prefix, then probability.
- Pairs and stripes produced the same rows in every step, and the same final files.

**Counters (from `_COUNTERS.tsv`):**

| Step | Counter | Pairs | Stripes |
|---|---|---|---|
| 1 | map output records | 19,216,344 | 19,216,344 |
| 1 | map output bytes | 383,263,220 | 517,777,628 |
| 1 | combine output records | 412,721 | 303,017 |
| 1 | reduce input groups (keys) | 412,721 | 271,691 |
| 1 | reduce shuffle bytes | 7,880,131 | 8,315,796 |
| 2 | map output records | 825,442 | 19,476 |
| 2 | map output bytes | 14,235,786 | 1,014,992 |
| 2 | reduce shuffle bytes | 264,357 | 317,152 |
| 2 | reduce input groups (keys) | 6,406 | 6,406 |
| 3 | map input records | 419,127 (Step 1 + table rows) | 412,721 (Step 1 only) |
| 3 | reduce shuffle bytes | 7,298,716 | none (map-only) |
| 3 | CPU time | 92.8 s | 41.4 s |
| 4 | map output bytes | 18,724,580 | 18,724,580 |
| 4 | reduce shuffle bytes | 9,227,523 | 11,267,082 |

**Step times** (EMR console, one run each, so differences of a few seconds are noise):

| Step | Pairs | Stripes |
|---|---|---|
| 1 count | 3:14 | 3:28 |
| 2 r table | 1:02 | 1:06 |
| 3 probability | 1:20 | 0:44 |
| 4 sort | 1:10 | 1:18 |
| total | 6:46 | 6:36 |

Step 3 is the one clear difference: stripes need no shuffle and no join. Scaling this sample linearly would have
underestimated the full run: Step 1 alone took about 2 hours on 8 core nodes.

## Tiny test, 7-8 Dec 2026 (first 1,000 records only; old stop-word rule)

Input: the first 1,000 records of one split of the real corpus (`--sample-records 1000 --sample-splits 1`),
2 x m4.large, all four steps for both styles. `N_TOTAL = 3690`, 13 trigrams.

- Pairs and stripes produced **identical rows** in Step 1, Step 2 (24 rows), Step 3 and the final output.
- Only 1 of the 13 trigrams got a probability (`! "" Authors`, P = 70/3690 = 0.01897). The other 12 were skipped as
  0/0 (`SKIPPED_ZERO_DENOMINATOR = 12`): their `r` has no row in the table. This was an artifact of the tiny sample:
  on 20 splits only 0.8% are skipped, and on the full corpus 0.07-0.09%.

| Step | Counter | Pairs | Stripes |
|---|---|---|---|
| 2 | map output records | 26 | 24 |
| 2 | map output bytes | 453 | 960 |
| 2 | combine input -> output records | 26 -> 24 | 24 -> 24 |
| 2 | reduce shuffle bytes | 263 | 315 |
| 3 | map input records | 37 (Step 1 + Step 2 rows) | 13 (Step 1 only) |
| 3 | reduce shuffle bytes | 567 | none (map-only) |
| 3 | trigrams skipped (0/0) | 12 | 12 |
| 4 | map output bytes / shuffle bytes | 44 / 62 | 44 / 62 |

Step 1 (earlier run, same sample): the combiner cut 799 map output records to 13 (267 shuffle bytes) in pairs and to 2
(253 shuffle bytes) in stripes; map output bytes were 13,460 (pairs) and 19,053 (stripes).

These numbers come from 13 trigrams, so they only show that the pipeline works.

## Step 4 sort balance (full corpus, 13 Dec 2026)

Step 4 range-partitions the probabilities into 16 reducers using boundaries taken from a sample of the input.
The output is globally ordered either way, but how evenly the records are spread depends on the sample.

| Run | Largest part file | Records in it | Share | Other 15 parts |
|---|---|---|---|---|
| pairs, cloud | `part-r-00002` | 663,518 | 8.8% | 389,043 to 652,499 records |
| stripes, cloud | `part-r-00015` | 7,194,681 | 95.5% | 11,309 to 39,573 records |
| stripes, output on Drive, re-sorted locally | `part-r-00001` | 628,975 | 8.35% | per-part counts in `reports/final-output-validation.json` |

Measured: in the stripes run one reducer received 95.5% of the 7,534,030 records. The pairs run was balanced. Both
runs produced the same bytes when the part files are concatenated, so only the distribution over the part files
differed. In the stripes cloud run Step 4 still took 1:56 h (pairs: 2:06 h), so the imbalance did not make it slower
at this size, but it means one reducer did almost all of the sorting work.

Hypothesis (not checked: the Step 3 output of the stripes run was not inspected): the original sampler took the same
number of records from every input file. The stripes Step 3 is map-only, so its output files differ a lot in size,
while the pairs Step 3 has 16 reducers and similar-sized files. Equal sampling from small and large files
over-represents the small ones, which puts all boundaries too low.

Fix: Step 4's sampler now samples in proportion to bytes (64 windows of up to 512 records, at most 10,000 sampled
prefixes, valid Hadoop splits for compressed input). `scripts/test-sort.py` reproduces the problem with eight small
shards and one large shard: the largest part now holds 14.5% of the records, and the output equals an independent
Python sort. The output on Drive (see the README) was re-sorted locally with the new sampler (16 reducers, same 7,534,030 records,
concatenated SHA-256 `f03b20f1ddd850bb7ef71a45a74afc0f8b5c510312d40aab4e7cb93a5ff1433c`, MD5
`df14272742bd55e4d6488ee0a8966a5f`, equal to the cloud output). The fixed sampler has not been run on EMR.

## Operational notes

- The AWS Learner Lab allows at most 9 running EC2 instances across all services, so a 9-instance cluster uses the
  whole allowance and runs must be sequential.
- Resetting the lab deletes the S3 bucket and everything in it. Download the output you need before resetting.
- EMR does not upload task stderr to S3 here (only step stdout), so diagnostics have to print to stdout.
