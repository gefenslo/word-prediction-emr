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
- [ ] Skipped 0/0 trigrams: 0.8% at 2% of the corpus (12 of 13 on the 1,000-record test). Re-measure on the
      full run; the probabilities of this 2% sample sum to 0.56, not 1.
- [ ] Probability format: all values are below 1e-3, so `Double.toString` prints scientific notation.

## Memory assumptions (fill in)

- Pairs: no memory assumptions. Step 1 and Step 2 sum numbers while streaming the values; Step 3 uses a
  secondary sort so the single Step 2 row of an `r` arrives first and the trigrams stream past it.
- Stripes, Step 1: the reducer holds one H_sum (the w3 -> counts stripe for a single w1 w2) in memory,
  because …
- Stripes, Step 2: each mapper holds at most 100,000 rows of 4 numbers (one per distinct `r` it has
  seen) before flushing, so its memory is bounded regardless of input size.
- Stripes, Step 3: each mapper holds the full Step 2 table: 4 numbers per *distinct* `r`. That is the number
  of different count values, not the number of n-grams. (Its real size is still to be measured from the
  full-corpus Step 2 output.) Reason for doing this: it makes the job map-only, with no shuffle and
  no reducer that would receive the huge group of the most frequent small `r`.
- Neither holds a table of r -> all its trigrams.
- Stop-word list (a few hundred words) is held in each mapper.

## 2% EMR test results (8 Dec 2026, sample only)

Input: 20 evenly spaced splits of the real corpus (`--sample-splits 20 --sample-records 1000000000`), about
2% of it. Cluster: 1 master + 4 core `m4.large` (`--instance-count 5`), 8 reducers (`--reducers 8`),
emr-5.36.2, combiner on. All four steps, pairs and stripes.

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

Step 3 is the one clear difference: stripes need no shuffle and no join. About 2.2% of the corpus took about
6.5 minutes of steps on 4 core nodes, so a full run on 8 core nodes is estimated at roughly 1.5-2.5 hours
(rough extrapolation; the large groups of small `r` in the pairs join are the main uncertainty).

## Tiny EMR test results (7-8 Dec 2026, first 1,000 records only)

Input: the first 1,000 records of one split of the real corpus (`--sample-records 1000 --sample-splits 1`),
2 x m4.large, combiner on, all four steps for both styles. `N_TOTAL = 3690`, 13 trigrams.

- Pairs and stripes produced **identical rows** in Step 1, Step 2 (24 rows), Step 3 and the final output.
- Only 1 of the 13 trigrams got a probability (`! "" Authors`, P = 70/3690 = 0.01897). The other 12 were
  skipped as 0/0 (`SKIPPED_ZERO_DENOMINATOR = 12`): with `r = r0 + r1` their `r` has no row in the table,
  which is keyed by single-part counts. This was an artifact of the tiny sample: at 2% only 0.8% are skipped
  (see the 2% results above).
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
- Analysis: 10 word pairs, top 5 next words each, and whether they make sense.

## Working together

- `main` should always compile. Work on a branch (`step1-count`, `step2-rtable`, …) and open a pull request.
- The other partner reviews each PR — you'll each be asked about the parts you didn't write.
