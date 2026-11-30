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
resources/stopwords.txt   replace with the list from the assignment archive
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
  -D input.format=text -D stopwords.path=resources/stopwords.txt \
  sample/sample-3gram.txt out/step1
```

(The steps don't parse `-D` options yet — TODO: use `ToolRunner`/`GenericOptionsParser`, or set them in code.)

## Run on EMR

1. `aws configure` on your computer (keys stay in `~/.aws/credentials` — never commit them).
2. Create a bucket; upload `target/dsp-ass2-1.0.jar` to `<bucket>/jars/` and `stopwords.txt` to `<bucket>/resources/`.
3. `aws emr create-default-roles` (once).
4. Run `dsp.Launcher pairs s3://<bucket>` (or `stripes`).
5. **Test on a small input first. Terminate the cluster and clean up S3 when done.**

## Open questions

- [ ] Which r goes in the final formula: r0 + r1 (whole corpus)? Ask Meni.
- [ ] How to split into parts: random per line (current plan) — note the choice in the final README.
- [ ] How Step 3 gets N from Step 1's counter.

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
