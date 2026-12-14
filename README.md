# DSP Assignment 2 — Knowledge-base for Word Prediction

Computes P(w1 w2 w3) for every trigram in the Google Books English 3-gram corpus using
**deleted estimation**, on Amazon EMR, in two styles: **pairs** and **stripes**.

**Due: 16/12**

The submission includes source code, final output, statistics and analysis reports, and reproducible
local checks. See [reports/validation.md](reports/validation.md) for validation results and measurement scope.

## Team

| Name | ID | Username |
| --- | --- | --- |
| Shilat Abuhatzira | 323105502 | shilatab@post.bgu.ac.il|
| Gefen Slodownik | 209189448 | gefenslo@post.bgu.ac.il |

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

**Which `r` and the 0/0 case.** Following Meni's clarification (email, 2 Dec 2026), the `r` used for a trigram in
Step 3 is its total count over both parts, `r = r0 + r1`; `N` is the total over both parts; undefined 0/0 cases are
ignored. A trigram whose `r` has no row in the Step 2 table (or whose row has `N0_r + N1_r = 0`) is therefore
**skipped** and counted in the Hadoop counter `SKIPPED_ZERO_DENOMINATOR`; it does not appear in the output. A
trigram whose row exists but has a zero numerator (`T01_r + T10_r = 0`) gets `P = 0` and is kept. The remaining
estimates are not renormalized, so their sum is below 1 (0.84 on the full corpus, see
[reports/run-results.md](reports/run-results.md)). `P` is an estimate for the whole trigram, not a conditional
probability normalized separately for each `w1 w2` prefix.

**Stop words:** a trigram is dropped if any of its words is in `resources/eng-stopwords.txt` (compared in
lower case) **or** is a token without a single letter or digit (`.`, `;`, `(`, `"`, `--`, `—`, ...). The assignment
allows a better list than the given one. Punctuation tokens carry no meaning (see
[reports/run-results.md](reports/run-results.md) for the effect of the rule). Punctuation lines are counted in
`STOP_WORD_INPUT_LINES`.



Step 2 and Step 3 (shared formula code: `dsp/common/DeletedEstimation.java`):

- **Step 2**, both styles, one row per `r` from Step 1's `(r0, r1)`: key `r0` gets `N0 += 1, T01 += r1`;
  key `r1` gets `N1 += 1, T10 += r0`. Pairs: one small record per contribution. Stripes: the mapper
  aggregates in memory (flushed at 100,000 rows) and emits one `{N0, T01, N1, T10}` stripe per `r`.
  Both have a Hadoop combiner (`-Duse.combiner=false` turns it off). Stripes additionally supports
  `-Duse.inmapper.combining=false`: it then emits two singleton stripes per input trigram and accumulates nothing
  across records. The defaults are unchanged.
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
  tools/               MalformedSampler: diagnostic (not part of the pipeline), see reports/run-results.md
resources/eng-stopwords.txt   stop-word list, packed into the jar (rebuild after changing it)
sample/sample-3gram.txt   tiny fake corpus for local tests
scripts/run-local.sh      runs Steps 1-4 and the hand-checked example locally
reports/                  statistics-and-analysis.md, run-results.md, Step 1 sample statistics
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
bash scripts/run-local.sh example   # Steps 2-3 on sample/example-step1, both styles, combiner on/off
bash scripts/run-local.sh chain     # Steps 1-4 on sample/sample-3gram.txt, both styles, combiner on/off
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
   and ignores it). `--no-combiner` turns only the Hadoop combiners of Steps 1 and 2 off. `--no-local-aggregation`
   also turns off the in-mapper aggregation of stripes Step 2, i.e. all cross-record local aggregation (for the
   with/without statistics).
   Example for a bigger run:
   `dsp.Launcher pairs s3://<bucket> --submit --instance-count 9 --reducers 16`.
6. **Test on a small input first. Terminate the cluster and clean up S3 when done.**

Each launcher invocation chooses a fresh output prefix under
`s3://<bucket>/output/<style>/<run-id>/`; log prefixes also include that run ID.
The four EMR steps remain sequential. Step 3 uses `ProbabilityStep`, so there is
no manually entered or placeholder N in the launcher. Step 1 metadata is written
only after its MapReduce job succeeds.

## Memory assumptions

- Pairs: no memory assumptions. Step 1 and Step 2 sum numbers while streaming the values; Step 3 uses a
  secondary sort so the single Step 2 row of an `r` arrives first and the trigrams stream past it.
- Stripes, Step 1: the reducer holds one H_sum (the w3 -> counts stripe for a single w1 w2) in memory,
  because its size is bounded by the number of different third words of one prefix, not by the corpus. Measured
  on the full corpus: 2.7 million prefixes with 7.5 million trigrams in total, so 2.75 third words on average, and
  at most 9,684 for the largest (`New York`). One such stripe is a few hundred KB at most.
- Stripes, Step 2: each mapper holds at most 100,001 rows of 4 numbers (one per distinct `r` it has
  seen) before flushing at the 100,000-row threshold (one input can add two new keys), so its memory is bounded
  regardless of input size. With in-mapper aggregation disabled it keeps no table entries across records.
- Stripes, Step 3: each mapper holds the full Step 2 table: 4 numbers per *distinct* `r`. That is the number
  of different count values, not the number of n-grams (12,722 rows on the full corpus, see
  [reports/run-results.md](reports/run-results.md)). Reason for doing this: it makes the job map-only, with no
  shuffle and no reducer that would receive the huge group of the most frequent small `r`.
- Neither holds a table of r -> all its trigrams.
- Stop-word list (a few hundred words) is held in each mapper; the punctuation rule needs no memory.

## Output

**Attached to the submission:** `output/final/` contains the full-corpus probabilities
(stripes, 13 Dec 2026), repartitioned locally on 14 Dec 2026 using the Step 4 sampler.
There are 16 files `part-r-00000` ... `part-r-00015`, with 7,534,030 lines in total (307 MiB).
Read the part files in name order: prefixes ascend and probabilities descend within each prefix.
Every line is `w1 w2 w3<TAB>P`. `_N_TOTAL` holds N. The largest part now holds 8.35% of records,
with all 7,534,030 records preserved. The concatenated output matches the recorded full-corpus hashes.

`output/counters/` contains the four **EMR** job-counter files. The **local** Step 4
counters are separate: `output/local-validation/step4-COUNTERS.tsv`. They must not be presented as EMR statistics.
No AWS account is required to read or verify the attached output:

```bash
python3 scripts/verify-output.py
```

The expected record count, N, concatenated SHA-256/MD5 and per-part hashes are in
[reports/final-output-validation.json](reports/final-output-validation.json).
To independently check the claimed full-corpus Pairs/Stripes equality, download the other run's complete final
part files, then run `python3 scripts/verify-output.py --compare-final /path/to/downloaded-pairs-final`.
This compares concatenated bytes, even when the part boundaries differ. The other run is not included here,
so its equality is still an author-reported result until this comparison is performed.

The same records, with the original part boundaries, are in S3 (it is deleted if the Learner Lab is reset, and the bucket is private to our AWS account):

```
s3://word-prediction-gefen-20261207/output/stripes/90dae07f-8d7f-42c3-a575-ab88aef7d355/final/
```

The authors report that the pairs run of the same day produced a byte-identical output (concatenated part files; see
[reports/run-results.md](reports/run-results.md)), so only one copy is attached. The Step 1-3 output and the logs are
under the same run ID in the bucket (`output/stripes/<run-id>/step1`, `step2`, `step3`, and `logs/<run-id>/`).

## Reports

- [reports/statistics-and-analysis.md](reports/statistics-and-analysis.md): the statistics of the full-corpus runs
  (map-to-reduce records, bytes and keys, pairs vs stripes) and the analysis of 10 word pairs.
- [reports/run-results.md](reports/run-results.md): results of every EMR run (full corpus, 20 splits, tiny test), step
  times, filtering counters, malformed lines and the effect of the punctuation stop-word rule.

## Sorting regression checks

After building and generating `target/classpath.txt` (the local test script does both), run:

```bash
python3 scripts/test-sort.py
```

The tests compare multi-reducer output with an independent Python sort on ties, empty input, heavily unequal
input shards and compressed text input. The byte-spaced sampler bounds its retained sample at 10,000 prefixes
and reads at most 512 lines from each of 64 windows by default. `sort.sample.splits` controls the window budget.
For compressed input it uses valid Hadoop splits instead of arbitrary compressed byte offsets; its balance is
therefore less representative. Sampling affects load balance, never the global order of the output.

## Working together

- `main` should always compile. Work on a branch (`step1-count`, `step2-rtable`, …) and open a pull request.
- The other partner reviews each PR — you'll each be asked about the parts you didn't write.
