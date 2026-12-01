# DSP Assignment 2 — Knowledge-base for Word Prediction

Computes P(w1 w2 w3) for every trigram in the Google Books English 3-gram corpus using
**deleted estimation**, on Amazon EMR, in two styles: **pairs** and **stripes**.

**Due: 16/12**

## Team

| Name | ID | Username | Owns |
| --- | --- | --- | --- |
| TODO | TODO | TODO | Partner A: Launcher, Step 1 (count), Step 4 (sort), statistics report |
| TODO | TODO | TODO | Partner B: Step 2 (N/T per r), Step 3 (probability), analysis report |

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

N = total trigram instances after stop-word filtering (Hadoop counter `N_TOTAL` in step 1).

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
6. **Test on a small input first. Terminate the cluster and clean up S3 when done.**

Each launcher invocation chooses a fresh output prefix under
`s3://<bucket>/output/<style>/<run-id>/`; log prefixes also include that run ID.
The four EMR steps remain sequential. Step 3 uses `ProbabilityStep`, so there is
no manually entered or placeholder N in the launcher. Step 1 metadata is written
only after its MapReduce job succeeds.

## Open questions

- [ ] Which r goes in the final formula: r0 + r1 (whole corpus)? Ask Meni.
- [ ] Confirm that the reproducible per-line split documented above suits the assignment.
- [x] Step 3 gets N via `_N_TOTAL` and `dsp.ProbabilityStep`, preserving its argument contract.

## Memory assumptions (fill in)

- Pairs: no memory assumptions.
- Stripes: the reducer holds one H_sum (the w3 -> count stripe for a single w1 w2) in memory, because …
- Neither holds a table of r -> all its trigrams.
- Stop-word list (a few hundred words) is held in each mapper.

## Reports (fill in)

- Statistics: map→reduce records, their size, and number of keys — pairs and stripes, each with and without local aggregation.
- Analysis: 10 word pairs, top 5 next words each, and whether they make sense.

## Working together

- `main` should always compile. Work on a branch (`step1-count`, `step2-rtable`, …) and open a pull request.
- The other partner reviews each PR — you'll each be asked about the parts you didn't write.
