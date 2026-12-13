# DSP Assignment 2 — Knowledge-base for Word Prediction

Computes P(w1 w2 w3) for every trigram in the Google Books English 3-gram corpus using
**deleted estimation**, on Amazon EMR, in two styles: **pairs** and **stripes**.

**Due: 16/12**

## Team

| Name | ID | Username |
| --- | --- | --- |
| Shilat Abuhatzira | 323105502 | |
| Gefen Slodownik | 209189448 | |

## Pipeline

Each step is one MapReduce job. **These formats are the contract between steps** — change them only after agreeing together.

| Step | Class | Input | Output (tab-separated) |
| --- | --- | --- | --- |
| 1. Count | `Step1Count` | corpus lines | `w1 w2 w3  r0  r1` |
| 2. N/T per r | `Step2RTable` | step 1 | `r  N0_r  T01_r  N1_r  T10_r` |
| 3. Probability | `Step3Probability` | steps 1 + 2 | `w1 w2 w3  P` |
| 4. Sort | `dsp.sort.Step4Sort` (shared) | step 3 | sorted by w1 w2 asc, then P desc |

Formula:

```
P_del = (T01_r + T10_r) / (N * (N0_r + N1_r))
```

N = total trigram instances after stop-word filtering, over both parts (Hadoop counter `N_TOTAL` in step 1).

**Stop words:** a trigram is dropped if any of its words is in `resources/eng-stopwords.txt` (compared in
lower case) **or** is a token without a single letter or digit (`.`, `;`, `(`, `"`, `--`, `—`, ...). The assignment
allows a better list than the given one. Punctuation tokens carry no meaning: of the 34.8 million distinct trigrams
the first full run kept, 78% contained one (the new run keeps 7.5 million). Punctuation lines are counted in
`STOP_WORD_INPUT_LINES`.

**Decisions from Meni (email, 2 Dec 2026):** a trigram's `r` is its total count over both parts,
`r = r0 + r1`; `N` is the total over both parts; ignore 0/0 cases. In Step 3 a trigram whose `r`
has no row in the Step 2 table (or with `N0_r + N1_r = 0`) is therefore **skipped** and counted in
the Hadoop counter `SKIPPED_ZERO_DENOMINATOR`. It does not appear in the output.

Step 2 and Step 3 (shared formula code: `dsp/common/DeletedEstimation.java`):

- **Step 2**, both styles, one row per `r` from Step 1's `(r0, r1)`: key `r0` gets `N0 += 1, T01 += r1`;
  key `r1` gets `N1 += 1, T10 += r0`. Pairs: one small record per contribution. Stripes: the mapper
  aggregates in memory (flushed at 100,000 rows) and emits one `{N0, T01, N1, T10}` stripe per `r`.
  Both have a combiner (`-Duse.combiner=false` turns it off).
- **Step 3 pairs**: reduce-side join on `r`. The key is `(r, tag)`, sorted so the Step 2 row of an `r`
  arrives first and the trigrams then stream past it; no group is held in memory.
- **Step 3 stripes**: map-only. Every mapper loads the whole Step 2 table (4 numbers per *distinct*
  `r`) and writes `P` directly: no shuffle, and no single reducer for the huge `r = 1` group.

## Project layout

```
src/main/java/dsp/
  Launcher.java        starts the EMR cluster (runs on your computer)
  common/              shared: line parsing, stop words, counters, job helpers
  pairs/               Step1-3, pairs style
  stripes/             Step1-3, stripes style
  sort/                Step4, shared
  tools/               MalformedSampler: diagnostic (not part of the pipeline), see "Malformed input lines"
resources/eng-stopwords.txt   stop-word list, packed into the jar (rebuild after changing it)
sample/sample-3gram.txt   tiny fake corpus for local tests
```

## Build

```
mvn package          # -> target/dsp-ass2-1.0.jar
```

## Run locally (no AWS cost)

Plain-text input instead of the real SequenceFiles:

```
hadoop jar target/dsp-ass2-1.0.jar dsp.pairs.Step1Count \
  -D input.format=text \
  sample/sample-3gram.txt out/step1
```

Both Step 1 implementations parse Hadoop `-D` options. Use `-Duse.combiner=false`
to disable their combiner. `split.seed` defaults to `0`: both styles assign a row
to part 0/1 from the lowest bit of SHA-256(seed + NUL + raw UTF-8 row).
The entire count of that row goes to the selected part. This is reproducible
across retries and styles; it does not guarantee equal instance counts per part.

After Step 1 succeeds, its output directory also contains:

- `_N_TOTAL`: one decimal integer, read from the successful job's `N_TOTAL` counter.
- `_COUNTERS.tsv`: Hadoop counters as `group`, `counter`, `value` columns.

The underscore prefix makes Hadoop ignore these metadata files when reading
the directory as the input of a later step. The trigram data format is unchanged.

### Passing N to Step 3

The launcher calls `dsp.ProbabilityStep` with four arguments:

```
<pairs|stripes> <step1-directory> <step2-directory> <step3-output>
```

It reads `<step1-directory>/_N_TOTAL`, then invokes the selected style's
`Step3Probability.main` with the existing four positional arguments:

```
<step1-directory> <step2-directory> <step3-output> <N>
```

Appending `--dry-run` to `ProbabilityStep` prints the class and arguments without
running Step 3. N=0 is rejected because probability estimation would divide by zero.
The wrapper's generic options configure metadata access; Step 3 continues to own
its job configuration, as when its main method is called directly.

### Run Steps 1-4 and the tests locally

`scripts/run-local.sh` runs the steps in Hadoop local mode (needs only Java and Maven; no Hadoop
install and no AWS). Output goes to `out/local-<mode>/`.

```
scripts/run-local.sh example   # Steps 2-3 on sample/example-step1, both styles, combiner on/off
scripts/run-local.sh chain     # Steps 1-4 on sample/sample-3gram.txt, both styles, combiner on/off
```

- `example` is the assignment's own example turned into six trigrams, checked by hand: its `r = 1`
  row is `N0=3, T01=4, N1=3, T10=2`, as in the PDF. Expected files: `sample/example-expected-step2.tsv`
  and `sample/example-expected-step3.tsv` (three trigrams with `P = 1/12`; three skipped because their
  `r = 3` has no table row).
- `chain` fails unless the final sorted output is identical for pairs/stripes, with and without combiner.
  On this tiny sample every `P` is `0.0`: the trigrams' totals only appear in one part, so the `T`
  values are 0. That is expected here, not a bug.

## Run on EMR

1. `aws configure` on your computer (keys stay in `~/.aws/credentials` — never commit them).
2. Create a bucket; upload `target/dsp-ass2-1.0.jar` to `<bucket>/jars/` (the stop-word list is inside it).
3. `aws emr create-default-roles` (once).
4. Inspect `dsp.Launcher pairs s3://<bucket> --dry-run` (or `stripes`). This is also
   the default mode: it does not create an AWS client or submit a cluster.
5. Once all four implementations have been integrated, use `--submit` for an actual
   run. The release, instance types, region and roles are still inherited from the
   starter launcher; check the actual AWS environment before the first cloud run.
   `--input <path>` replaces the full corpus with a small test input.
   `--instance-count <n>` sets the cluster size (default 2 = 1 master + 1 core node; n counts the master) and
   `--reducers <n>` sets the reducer count of Steps 1-4 (default: each step's own; Step 3 stripes is map-only
   and ignores it). Example for a bigger run:
   `dsp.Launcher pairs s3://<bucket> --submit --instance-count 9 --reducers 16`.
6. **Test on a small input first. Terminate the cluster and clean up S3 when done.**

Each launcher invocation chooses a fresh output prefix under
`s3://<bucket>/output/<style>/<run-id>/`; log prefixes also include that run ID.
The four EMR steps remain sequential. Step 3 uses `ProbabilityStep`, so there is
no manually entered or placeholder N in the launcher. Step 1 metadata is written
only after its MapReduce job succeeds.

## Open questions

- [x] Which r goes in the final formula? Meni (2 Dec 2026): `r = r0 + r1`, N over both parts, ignore 0/0 (skipped).
- [ ] Confirm that the reproducible per-line split documented above suits the assignment.
- [ ] Confirm with Meni that "the stripes reducer may keep H_sum in memory" also covers the Step 2 table kept in
      memory by Step 3 stripes (4 numbers per distinct `r`). If not, switch Step 3 stripes to the pairs join.
- [x] Step 3 gets N via `_N_TOTAL` and `dsp.ProbabilityStep`, preserving its argument contract.
- [x] Skipped 0/0 trigrams on the full corpus: 7,023 of 7,541,053 (0.09%; 0.07% in the first run with the old stop-word
      rule). The 12-of-13 on the 1,000-record test was an artifact of the tiny sample.
- [x] Why are 15% of Step 1's input lines "malformed"? They are entries with only one or two words in the first
      column (a blank third token); dropping them is intended. See "Malformed input lines".
- [ ] The probabilities of the full run sum to 0.84, not 1 (0.70 in the first run with the old stop-word rule; 0.56
      on the 20-split sample, old rule). Probably a consequence
      of using `r = r0 + r1` with a table keyed by single-part counts and of unseen trigrams having no output;
      to be explained in the analysis report.
- [ ] Probability format: all values are below 1e-3, so `Double.toString` prints scientific notation.

## Memory assumptions (fill in)

- Pairs: no memory assumptions. Step 1 and Step 2 sum numbers while streaming the values; Step 3 uses a
  secondary sort so the single Step 2 row of an `r` arrives first and the trigrams stream past it.
- Stripes, Step 1: the reducer holds one H_sum (the w3 -> counts stripe for a single w1 w2) in memory,
  because …
- Stripes, Step 2: each mapper holds at most 100,000 rows of 4 numbers (one per distinct `r` it has
  seen) before flushing, so its memory is bounded regardless of input size.
- Stripes, Step 3: each mapper holds the full Step 2 table: 4 numbers per *distinct* `r`. That is the number
  of different count values, not the number of n-grams. (Measured on the full corpus: 12,722 rows, well under
  1 MB of text, for 7.5 million distinct trigrams; 49,244 rows for 34.8 million with the old stop-word rule.) Reason for doing this: it makes the job map-only, with no shuffle and
  no reducer that would receive the huge group of the most frequent small `r`.
- Neither holds a table of r -> all its trigrams.
- Stop-word list (a few hundred words) is held in each mapper; the punctuation rule needs no memory.

## Full-corpus run results (13 Dec 2026, pairs, with the punctuation stop-word rule)

Whole corpus (1,823 input splits), pairs style, combiner on, stop words = list **plus** tokens without a letter
or digit. Cluster: 1 master + 8 core `m4.large` (`--instance-count 9`), 16 reducers (`--reducers 16`),
emr-5.36.2. This is the run behind the analysis report. An earlier full run (12 Dec, old stop-word rule) is
compared at the end of this section. The same full run was also done in the **stripes** style (13 Dec, same cluster,
reducers and jar): its final output is **byte-identical to pairs** (same 7,534,030 lines; the MD5 of all part files
concatenated matches, and so do the Step 2 table, `N_TOTAL` and every counter of the filtering). Only the part-file
boundaries differ, because the range partitioner picks them from a sample.

| Step | Pairs (EMR console) | Stripes (EMR console) | Pairs on the 20-split sample (old rule; 4 core nodes, 8 reducers) |
|---|---|---|---|
| 1 count (1,823 map tasks) | 1 h 47 min | 1 h 58 min | 3 min 14 s |
| 2 r table | 1 min 14 s | 2 min 0 s | 1 min 2 s |
| 3 probability | 1 min 50 s | 1 min 8 s | 1 min 20 s |
| 4 sort | 2 min 6 s | 1 min 56 s | 1 min 10 s |
| total | about 1 h 52 min | about 2 h 3 min | 6 min 46 s |

Step 1 reads the whole corpus and dominates. Steps 2-4 work on the 7.5 million distinct trigrams that Step 1
leaves and finish in a couple of minutes each; most of that is fixed job startup. Stripes is about 10 minutes slower
in Step 1 (bigger map output, see below) and faster in Step 3, which is map-only. Each style was run once, so
differences of a few minutes may also be cluster noise.

**Results:**

- Step 1 read 12,368,376,963 records: 10,203,014,599 (82.5%) contained stop words (including punctuation tokens),
  1,868,195,127 (15.1%) were dropped as malformed (see below), 297,167,237 (2.4%) were kept. After the combiner
  this is **7,541,053 distinct trigrams**, and `N_TOTAL = 1,429,247,979`.
- Step 2: the r table has **12,722 rows** (the largest `r` is 1,943,530).
- Step 3: **7,534,030 probabilities**; 7,023 trigrams (**0.09%**) skipped as 0/0.
  The probabilities lie between 2.1e-8 and 8.5e-5 and sum to 0.84 (all printed in scientific notation). One
  trigram (`2009 Cengage Learning`) has P = 0.0: no other trigram has its `r` in the other part, so `T01 + T10 = 0`.
- Step 4: 7,534,030 lines in 16 range-partitioned part files (307 MB): prefixes ascending, probability
  descending inside a prefix.

| Step | Counter | Pairs, full corpus |
|---|---|---|
| 1 | map output records / bytes | 297,167,237 / 7,466,304,478 |
| 1 | combine output records | 7,541,095 |
| 1 | reduce input groups (keys) | 7,541,053 |
| 1 | reduce shuffle bytes | 186,262,500 |
| 2 | map output records / bytes | 15,082,106 / 258,932,506 |
| 2 | combine output records | 65,342 |
| 2 | reduce input groups (keys) | 12,722 |
| 2 | reduce shuffle bytes | 952,493 |
| 3 | map input records (Step 1 + table rows) | 7,553,775 |
| 3 | reduce input groups (keys) | 18,055 |
| 3 | reduce shuffle bytes | 141,984,283 |
| 4 | map output records / bytes | 7,534,030 / 382,274,125 |
| 4 | reduce shuffle bytes | 157,809,308 |

**Pairs vs stripes, full corpus** (combiner on; stripes counters from the 13 Dec stripes run):

| Step | Counter | Pairs | Stripes |
|---|---|---|---|
| 1 | map output records | 297,167,237 | 297,167,237 |
| 1 | map output bytes | 7,466,304,478 | 9,546,475,137 |
| 1 | combine output records | 7,541,095 | 6,897,555 |
| 1 | reduce input groups (keys) | 7,541,053 | 2,740,199 |
| 1 | reduce shuffle bytes | 186,262,500 | 203,319,381 |
| 2 | map output records / bytes | 15,082,106 / 258,932,506 | 65,249 / 3,488,714 |
| 2 | reduce input groups (keys) | 12,722 | 12,722 |
| 2 | reduce shuffle bytes | 952,493 | 1,110,394 |
| 3 | records shuffled to reducers | 7,553,775 (141,984,283 bytes) | none: map-only |
| 4 | reduce shuffle bytes | 157,809,308 | 191,373,182 |

- **Step 1:** stripes groups all third words of a `w1 w2` prefix under one key, so it has 2.7 million keys instead of
  7.5 million, but its map output is 28% larger in bytes (a stripe carries the third words as strings) and its
  shuffle is about 9% larger. Probably most `w1 w2` prefixes have only a few third words, so grouping saves little
  (not measured).
- **Step 2:** in-mapper aggregation keeps the stripes mappers' output at 65,249 records instead of 15 million, but
  the shuffle is about the same size, since the pairs combiner already reduces its records to 65,342.
- **Step 3:** stripes needs no shuffle, because every mapper holds the 12,722-row r table; pairs shuffles the trigrams
  to a reducer for the join.
- **Step 4** is the same job in both styles with the same 7,534,030 records and the same map output bytes
  (382,274,125); the shuffle bytes differ (compressed size), probably because the input is split into files
  differently. It says nothing about pairs vs stripes.
- Full-corpus runs with the combiner turned off were not done (cost). The with/without-combiner comparison for
  Step 1 is in `reports/step1-local-statistics.md` and `reports/step1-emr-statistics.md` (sample runs).

**Effect of the punctuation rule** (same input, same cluster, first run = old stop-word rule):

| | 12 Dec (old rule) | 13 Dec (new rule) |
|---|---|---|
| Lines with stop words | 8,870,966,562 (71.7%) | 10,203,014,599 (82.5%) |
| Lines kept | 1,629,215,274 (13.2%) | 297,167,237 (2.4%) |
| Distinct trigrams | 34,818,404 | 7,541,053 |
| `N_TOTAL` | 13,418,288,682 | 1,429,247,979 |
| r-table rows | 49,244 | 12,722 |
| Skipped 0/0 | 25,161 (0.07%) | 7,023 (0.09%) |
| Sum of P | 0.70 | 0.84 |
| Final output | 1.3 GB | 307 MB |
| Step 1 / total time | 2 h 2 min / about 2 h 9 min | 1 h 47 min / about 1 h 52 min |

### Malformed input lines

`NgramLine.parse` drops a line when it has fewer than 3 tab-separated columns, when its first column is not
exactly 3 words, or when the year or count is not a number. On the full corpus 15.1% of the lines were dropped.
`dsp.tools.MalformedSampler` (run on EMR over 5 evenly spaced splits, 300,000 records each) found that **all** of
them fail the word-count test and none of the other two. They are entries with a **single word** (35%, for example
`"! `) or **two words** (65%, for example `"! Alleluia `) in the first column, i.e. a blank third (and sometimes
second) token, so they are not trigrams of three words and are dropped on purpose. In that sample they were 8.0%
of the lines, between 3% and 13% by split. EMR did not upload the map tasks' stderr to S3 here, so the tool prints
to the step's stdout.

## 20-split EMR test results (8 Dec 2026, about 1.1% of the corpus, sample only)

Input: 20 evenly spaced splits of the real corpus (`--sample-splits 20 --sample-records 1000000000`), i.e. 20 of
its 1,823 splits (about 1.1%). Cluster: 1 master + 4 core `m4.large` (`--instance-count 5`), 8 reducers (`--reducers 8`),
emr-5.36.2, combiner on. All four steps, pairs and stripes. **These runs used the old stop-word rule** (before
punctuation tokens became stop words), so their record counts are higher than a run with the current jar would give.

**Pipeline results (identical in both styles):**

- Step 1 read 134,713,872 records: 93,339,631 (69.3%) contained stop words, 22,157,897 (16.4%) were
  malformed, 19,216,344 (14.3%) were kept. After the combiner this is 412,721 distinct trigrams;
  `N_TOTAL = 150,639,231`.
- Step 2 table: only 6,406 rows (one per distinct `r`; the largest `r` is 1,246,209). This supports keeping it
  in memory in Step 3 stripes.
- Step 3 wrote 409,420 probabilities and skipped 3,301 trigrams as 0/0 (**0.8%**). The probabilities lie between
  2.0e-7 and 2.3e-4 and sum to 0.56 over this sample.
- Step 4: 409,420 lines in 8 range-partitioned part files, globally ordered by prefix, then probability.
- Pairs and stripes produced the same rows in every step, and the same final files.
- All probabilities are written with `Double.toString`, i.e. in scientific notation (`2.437142364997072E-6`).
  Step 4 reads them correctly; whether to print plain decimals is still to be decided.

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

Step 3 is the one clear difference: stripes need no shuffle and no join. These 20 splits took about
6.5 minutes of steps on 4 core nodes. The full run (see above) needed about 2 hours for Step 1 alone on
8 core nodes, so scaling this sample linearly underestimated it.

## Tiny EMR test results (7-8 Dec 2026, first 1,000 records only)

Input: the first 1,000 records of one split of the real corpus (`--sample-records 1000 --sample-splits 1`),
2 x m4.large, combiner on, all four steps for both styles. `N_TOTAL = 3690`, 13 trigrams.

- Pairs and stripes produced **identical rows** in Step 1, Step 2 (24 rows), Step 3 and the final output.
- Only 1 of the 13 trigrams got a probability (`! "" Authors`, P = 70/3690 = 0.01897). The other 12 were
  skipped as 0/0 (`SKIPPED_ZERO_DENOMINATOR = 12`): with `r = r0 + r1` their `r` has no row in the table,
  which is keyed by single-part counts. This was an artifact of the tiny sample: on 20 splits only 0.8% are skipped,
  and on the full corpus 0.07% (see above).
- Each step folder now holds `_COUNTERS.tsv`, written by the driver after the job succeeds.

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

Step 1 (earlier run, same sample): the combiner cut 799 map output records to 13 (267 shuffle bytes) in pairs
and to 2 (253 shuffle bytes) in stripes; map output bytes were 13,460 (pairs) and 19,053 (stripes).

These numbers come from 13 trigrams, so they only show that the pipeline works; they say nothing about
the full corpus, where the combiner and in-mapper combining should matter much more.

## Reports (fill in)

- Statistics: map→reduce records, their size, and number of keys — pairs and stripes, each with and without local aggregation.
  The counters are in the result tables above: full corpus for both styles (combiner on) and 20 splits for both
  styles (combiner on, old stop-word rule). With vs without combiner: `reports/step1-local-statistics.md` and
  `reports/step1-emr-statistics.md` (Step 1, sample runs).
- Analysis: 10 word pairs, top 5 next words each, and whether they make sense. Source: the final output of the
  full-corpus pairs run with the punctuation stop-word rule (13 Dec); also in
  [reports/analysis-word-pairs.md](reports/analysis-word-pairs.md). Words are case-sensitive. The comments are drafts.

| Word pair | Top 5 next words | Does it make sense? |
|---|---|---|
| public health | programs, officials, program, education, service | Sensible. |
| stock market | prices, crashed, boom, collapse, speculation | Sensible; fits the history of the market. |
| social security | program, programs, numbers, systems, payments | Sensible. |
| human rights | groups, movement, law, record, policy | Sensible: typical collocations. |
| high school | principal, building, dropouts, program, courses | Sensible. |
| blood pressure | readings, falls, rises, monitoring, measurements | Sensible: medical usage. |
| air force | base, officer, officers, personnel, units | Sensible, singular and plural. |
| supreme court | shall, justice, held, judges, justices | Mostly sensible; "shall" probably comes from legal texts. |
| White House | Office, conference, lawn, Press, grounds | Sensible; case-sensitive ("white house" is a different pair). |
| world war | II, broke, began, came, brought | Sensible; only 64 continuations (mostly capitalised "World War"). |

  Before the punctuation rule, 9 of the 10 lists contained punctuation tokens (see the analysis report). The
  probabilities are small (1e-6 to 1e-5) because each is that of the whole trigram in the corpus, not of the
  third word given the pair; only the order within a prefix matters.

## Working together

- `main` should always compile. Work on a branch (`step1-count`, `step2-rtable`, …) and open a pull request.
- The other partner reviews each PR — you'll each be asked about the parts you didn't write.
