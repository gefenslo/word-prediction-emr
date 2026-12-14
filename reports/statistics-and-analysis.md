# Statistics and analysis (full-corpus runs)

> Measurement scope: the EMR figures describe the cloud runs dated 13–14 Dec 2026.
> The attached final output was also sorted locally on 14 Dec; its concatenated bytes match the cloud output.
> Local Step 4 counters are recorded separately and are not EMR performance measurements.
> See [validation.md](validation.md) for the validation results and output provenance.
> The standalone ZIP contains one full output; full-corpus Pairs/Stripes equality is recorded in the run report.


Both parts use the two full-corpus runs of 13 Dec 2026 (pairs and stripes, whole corpus of 1,823 splits, 9 instances,
16 reducers, combiner on, final stop-word rule). Step times, filtering counters and the smaller test runs are in
[run-results.md](run-results.md). The with/without local aggregation comparison (Part 1b) uses a 20-split sample.

## Bottom lines (statistics)

1. **The result never depends on the style or on local aggregation.** Pairs and stripes wrote byte-identical final output
   on the full corpus, and all five sample runs (combiner on, combiner off, all local aggregation off) did too.
   Everything below is about cost, not about correctness.
2. **Local aggregation is what saves network traffic.** In Step 1 the combiner reduces the records that reach the
   reducers by 39 times, on the sample and on the full corpus alike, and the shuffle by about 7 times on the sample
   (15.0 MB to 2.1 MB in pairs). In stripes Step 2 the in-mapper aggregation plays the same role: without it the mappers
   emit 175,872 records instead of 6,829 and the shuffle grows 8.6 times.
3. **Stripes does not win in Step 1 here.** It has far fewer keys (2.7 million instead of 7.5 million on the full corpus)
   but a 28% larger map output and a 9% larger shuffle, and its Step 1 took about 10 minutes longer. The reason is
   that a `w1 w2` prefix has only 2.75 distinct third words on average, so a stripe groups very little.
4. **Stripes wins in Step 3.** The map-only job with the r table in memory has no shuffle at all (pairs shuffles
   142 MB on the full corpus) and ran faster (1:08 against 1:50). The price is the assumption that the table, 12,722
   rows, fits in every mapper's memory; Meni has not yet confirmed that this is allowed.
5. **Step 1 dominates the time.** It took 1 h 47 min (pairs) and 1 h 58 min (stripes) of about 2 hours in total;
   Steps 2 to 4 take a few minutes each. On the small samples local aggregation saved bytes but no time, because job
   start-up dominates there.

## Bottom lines (analysis)

1. **The predictions make sense.** For all 10 word pairs the top five next words are natural collocations (for example
   `high school principal / building / courses`, `blood pressure readings`, `world war II`). The one odd entry is
   `shall` after `supreme court`, probably from legal texts.
2. **The punctuation rule removed the noise.** Before it, 9 of the 10 top-five lists contained punctuation tokens
   (`world war .`, `blood pressure )`); now none does and the lists are clearly more meaningful.
3. **Only the order is meaningful.** Each probability is that of the whole trigram in the corpus (around 1e-6), not of
   the third word given the pair, so the lists should be read by rank. The order probably follows how common each
   trigram is (we did not check this separately).
4. **The Ngram Viewer check agrees with the history.** "stock market collapse" peaks around 1930, "crashed" mostly in
   2005-2008, and "world war II" around 1950. This is an outside check on a newer edition of the data, since our
   output has no year.

## Part 1: statistics (map to reduce, pairs vs stripes)

The numbers are Hadoop job counters of the full runs (the `_COUNTERS.tsv` files written by the driver).

For every step that uses reducers the table gives the same five metrics: the records and bytes the mappers emit
(`map output`, bytes before compression), the records that actually arrive at the reducers (`reduce input records`,
after the combiner), the bytes that cross the network (`reduce shuffle bytes`, compressed) and the number of distinct
keys (`reduce input groups`). Step 3 of stripes is map-only, so it has no reducer metrics.

| Step | Metric | Pairs | Stripes |
|---|---|---|---|
| 1 | map output records | 297,167,237 | 297,167,237 |
| 1 | map output bytes | 7,466,304,478 | 9,546,475,137 |
| 1 | reduce input records (after combiner) | 7,541,095 | 6,897,555 |
| 1 | reduce shuffle bytes | 186,262,500 | 203,319,381 |
| 1 | distinct keys | 7,541,053 | 2,740,199 |
| 2 | map output records | 15,082,106 | 65,249 |
| 2 | map output bytes | 258,932,506 | 3,488,714 |
| 2 | reduce input records (after combiner) | 65,342 | 65,249 |
| 2 | reduce shuffle bytes | 952,493 | 1,110,394 |
| 2 | distinct keys | 12,722 | 12,722 |
| 3 | map output records | 7,553,775 | not relevant, map-only (7,534,030 records are written straight to the output) |
| 3 | map output bytes | 252,778,706 | not relevant, map-only |
| 3 | reduce input records | 7,553,775 | not relevant, map-only |
| 3 | reduce shuffle bytes | 141,984,283 | not relevant, map-only |
| 3 | distinct keys | 18,055 | not relevant, map-only |
| 4 | map output records | 7,534,030 | 7,534,030 |
| 4 | map output bytes | 382,274,125 | 382,274,125 |
| 4 | reduce input records | 7,534,030 | 7,534,030 |
| 4 | reduce shuffle bytes | 157,809,308 | 191,373,182 |
| 4 | distinct keys | 7,534,030 | 7,534,030 |

**Reading the table**

- **Step 1.** Both styles emit 297 million records, one per surviving trigram line. Stripes groups the third words of
  a `w1 w2` prefix under one key, so it has 2.7 million keys instead of 7.5 million, but its map output is 28% larger in
  bytes (a stripe carries the third words as strings) and its shuffle is about 9% larger. Grouping saves little
  because most `w1 w2` prefixes have only a few third words: in the final output there are 2,739,946 prefixes for
  7,534,030 trigrams, an average of 2.75 per prefix (the largest is `New York` with 9,684). A stripe with so few
  entries is hardly smaller than its entries as separate pairs, and it carries the overhead of the map structure.
- **Step 2.** In-mapper aggregation keeps the stripes mappers' output at 65,249 records instead of 15 million (and
  3.5 MB instead of 259 MB). The shuffle is about the same size, because the pairs combiner already reduces its
  records to 65,342.
- **Step 3.** Stripes needs no shuffle: every mapper holds the 12,722-row r table. Pairs shuffles 142 MB to join the
  trigrams with the table.
- **Step 4** is the same job in both styles, with the same records and map output bytes. The shuffle bytes differ
  (compressed size), probably because the input is split into files differently; it says nothing about pairs vs stripes.
- **Without local aggregation.** The full-corpus runs used the Hadoop combiner and, in stripes Step 2, the in-mapper
  aggregation (a full run without them would cost about two more hours of a 9-instance cluster each). The
  comparison with and without local aggregation is therefore measured on a sample, in Part 1b.

## Part 1b: with and without local aggregation (20-split sample)

Five EMR runs on the same input: 20 evenly spaced splits of the corpus (about 1.1%), 1 master + 4 core nodes,
8 reducers, final stop-word rule, 13 and 14 Dec 2026. Two mechanisms aggregate locally, before the shuffle:
the **Hadoop combiner** of Steps 1 and 2 (`--no-combiner` turns it off) and, in stripes Step 2 only, the
**in-mapper aggregation** (a table in the mapper that is flushed at the end; `--no-local-aggregation` turns off both).
Pairs has no in-mapper aggregation, so for pairs "no combiner" is "no local aggregation". The five configurations:

| Name in the tables | Hadoop combiner | In-mapper aggregation (stripes Step 2) |
|---|---|---|
| Pairs, no local aggregation | off | none in pairs |
| Pairs, combiner | on | none in pairs |
| Stripes, all on | on | on |
| Stripes, no combiner | off | on |
| Stripes, no local aggregation | off | off |

All five runs wrote byte-identical final output (86,833 probabilities, `N_TOTAL = 16,765,010`), so local aggregation
changes the cost, not the result. Steps 3 and 4 have no combiner, so their counters do not depend on it.

| Step | Metric | Pairs, no local aggr. | Pairs, combiner | Stripes, all on | Stripes, no combiner | Stripes, no local aggr. |
|---|---|---|---|---|---|---|
| 1 | map output records | 3,443,565 | 3,443,565 | 3,443,565 | 3,443,565 | 3,443,565 |
| 1 | map output bytes | 86,380,333 | 86,380,333 | 110,485,288 | 110,485,288 | 110,485,288 |
| 1 | reduce input records | 3,443,565 | 87,936 | 80,167 | 3,443,565 | 3,443,565 |
| 1 | reduce shuffle bytes | 15,017,923 | 2,060,437 | 2,265,712 | 15,587,214 | 15,587,214 |
| 1 | distinct keys | 87,936 | 87,936 | 74,976 | 74,976 | 74,976 |
| 2 | map output records | 175,872 | 175,872 | 6,829 | 6,829 | 175,872 |
| 2 | map output bytes | 3,020,044 | 3,020,044 | 363,097 | 363,097 | 7,033,760 |
| 2 | reduce input records | 175,872 | 6,839 | 6,829 | 6,829 | 175,872 |
| 2 | reduce shuffle bytes | 845,238 | 95,971 | 120,158 | 120,158 | 1,033,051 |
| 2 | distinct keys | 2,083 | 2,083 | 2,083 | 2,083 | 2,083 |
| 3 | map output records | 90,019 | 90,019 | not relevant, map-only | not relevant, map-only | not relevant, map-only |
| 3 | map output bytes | 2,989,921 | 2,989,921 | not relevant | not relevant | not relevant |
| 3 | reduce input records | 90,019 | 90,019 | not relevant | not relevant | not relevant |
| 3 | reduce shuffle bytes | 1,891,657 | 1,891,657 | not relevant | not relevant | not relevant |
| 3 | distinct keys | 2,937 | 2,937 | not relevant | not relevant | not relevant |
| 4 | map output records / bytes | 86,833 / 4,399,108 | 86,833 / 4,399,108 | 86,833 / 4,399,108 | 86,833 / 4,399,108 | 86,833 / 4,399,108 |
| 4 | reduce input records | 86,833 | 86,833 | 86,833 | 86,833 | 86,833 |
| 4 | reduce shuffle bytes | 2,289,052 | 2,289,052 | 2,736,796 | 2,736,796 | 2,736,796 |
| 4 | distinct keys | 86,833 | 86,833 | 86,833 | 86,833 | 86,833 |

(Stripes Step 3 is map-only: it writes its 86,833 probabilities straight to the output, so it has no map-to-reducer
records, bytes or keys.)

**Reading the table**

- **Step 1, the combiner matters a lot.** Without it every one of the 3.4 million map output records crosses the
  network; with it only 87,936 (pairs) or 80,167 (stripes) do, a reduction of 39 to 43 times in records and of about 7
  times in shuffle bytes (15.0 MB to 2.1 MB in pairs, 15.6 MB to 2.3 MB in stripes). The map output itself is
  unchanged, because the combiner runs after the mapper has emitted it. Stripes Step 1 has no in-mapper
  aggregation, so "no combiner" and "no local aggregation" are the same there.
- **Step 1, pairs vs stripes.** Without a combiner the two styles ship about the same bytes (15.0 vs 15.6 MB). Stripes
  has 15% fewer keys (74,976 vs 87,936, one per `w1 w2` instead of one per trigram) but a 28% larger map output
  (110 MB vs 86 MB), the same ratio as on the full corpus.
- **Step 2, pairs:** the combiner cuts the records reaching the reducers from 175,872 to 6,839 (26 times) and the
  shuffle from 845 KB to 96 KB.
- **Step 2, stripes: the in-mapper aggregation does the combiner's work.** With it on, the mappers emit only 6,829
  records, and the Hadoop combiner has nothing left to merge (6,829 in and out), so "all on" and "no combiner" are
  the same. With all local aggregation off, stripes Step 2 emits two singleton stripes per trigram: 175,872 records
  (the same count as pairs without a combiner) but 7.0 MB of map output, more than twice pairs' 3.0 MB because each
  stripe is a `MapWritable`, and a shuffle of 1.03 MB, 8.6 times the 120 KB with the in-mapper aggregation. We did not
  run the combiner alone with the in-mapper aggregation off, so the combiner's own effect on stripes Step 2 is not
  isolated.
- **Step 3:** pairs has to shuffle 1.9 MB to join the trigrams with the table; stripes has no shuffle.
- **Step 4** is the same job in both styles (same records and map output bytes); the shuffle bytes differ only through
  the way the input is split into files.
- **Sample, not full corpus.** These are 1.1% of the corpus, so absolute numbers are about 85 times smaller than in
  Part 1. The ratios are what carry over: the combiner cut Step 1's records by 39 times on this sample (3,443,565 to
  87,936) and by 39 times on the full corpus too (297,167,237 to 7,541,095, in Part 1), so the sample is
  representative for this saving. The full-corpus run without local aggregation was not measured.

**Step times** (EMR console, one run each; differences of a few seconds are noise, and the cluster start-up varies):

| Step | Pairs, no local aggr. | Pairs, combiner | Stripes, all on | Stripes, no combiner | Stripes, no local aggr. |
|---|---|---|---|---|---|
| 1 count | 2:45 | 2:51 | 4:13 | 3:02 | 2:52 |
| 2 r table | 1:10 | 1:04 | 1:00 | 1:00 | 1:00 |
| 3 probability | 1:16 | 1:16 | 0:42 | 0:46 | 0:42 |
| 4 sort | 1:20 | 1:05 | 1:00 | 1:04 | 1:04 |
| total | about 6:30 | about 6:15 | about 6:55 | about 5:50 | about 5:40 |

Local aggregation does not make these small runs faster: Step 1 took about the same with and without it, and so did
Step 2. At this size the job is dominated by start-up, and the saving in shuffle bytes (13 MB in Step 1) is too small
to show in the time.

## Part 2: analysis (next-word predictions for 10 word pairs)

Source: final output of the full-corpus pairs run with the punctuation stop-word rule (7,534,030 trigrams, sorted by `w1 w2` ascending, then probability descending).
The stripes run on the same input gives byte-identical output, so the lists are the same for both styles.
Each list is the first five lines for the prefix. Words are case-sensitive. Tokens without a letter or digit (`.`, `;`, `(`, ...) are stop words, so no trigram contains punctuation.

| Word pair | Continuations in the output | Top 5 next words (probability) | Does it make sense? |
|---|---|---|---|
| public health | 652 | `programs` (8.87e-06), `officials` (8.83e-06), `program` (5.69e-06), `education` (5.43e-06), `service` (5.27e-06) | Sensible: public health programs / officials / education / service. |
| stock market | 346 | `prices` (3.85e-06), `crashed` (2.07e-06), `boom` (1.89e-06), `collapse` (1.41e-06), `speculation` (1.24e-06) | Sensible; crashed / boom / collapse / speculation fit the history of the stock market (see the Ngram Viewer check below). |
| social security | 250 | `program` (7.66e-06), `programs` (5.86e-06), `numbers` (3.71e-06), `systems` (3.4e-06), `payments` (3.36e-06) | Sensible: social security program / numbers / payments. |
| human rights | 511 | `groups` (7.88e-06), `movement` (6.38e-06), `law` (4.84e-06), `record` (3.57e-06), `policy` (3.46e-06) | Sensible: human rights groups / movement / law / record / policy. |
| high school | 1726 | `principal` (9.04e-06), `building` (8.17e-06), `dropouts` (7.34e-06), `program` (7.05e-06), `courses` (7.03e-06) | Sensible: high school principal / building / dropouts / courses. |
| blood pressure | 748 | `readings` (9.06e-06), `falls` (5.72e-06), `rises` (5.02e-06), `monitoring` (4.31e-06), `measurements` (3.88e-06) | Sensible: medical usage (readings, falls, rises, monitoring, measurements). |
| air force | 302 | `base` (2.81e-06), `officer` (1.92e-06), `officers` (1.7e-06), `personnel` (1.62e-06), `units` (1.29e-06) | Sensible: air force base / officer(s) / personnel / units. |
| supreme court | 157 | `shall` (4.11e-06), `justice` (2.55e-06), `held` (2.21e-06), `judges` (2.02e-06), `justices` (1.82e-06) | Mostly sensible: justice, held, judges, justices fit; "shall" probably comes from legal texts (e.g. "the Supreme Court shall ..."). |
| White House | 1386 | `Office` (8.64e-06), `conference` (3.98e-06), `lawn` (3.97e-06), `Press` (3.71e-06), `grounds` (2.84e-06) | Sensible: White House Office / conference / lawn / Press / grounds. Case-sensitive: "white house" is a different pair. |
| world war | 64 | `II` (9.01e-07), `broke` (5.24e-07), `began` (3.48e-07), `came` (2.8e-07), `brought` (2.57e-07) | Sensible: "world war II", "world war broke out / began / came". Few continuations (64) because the corpus is mostly capitalised "World War". |

**Comparison with the first full run (old stop-word list, punctuation allowed):** there, punctuation tokens made up part of the top 5 for 9 of the 10 pairs (all except `public health`) (`world war` had a `.` first and "II" only fifth; `blood pressure` had `)` first). With the punctuation rule every top-5 list consists of words, and the results are clearly more meaningful (for example `world war II` is now first, `high school principal` replaced `high school class`).

## Additional check: when were "stock market crashed / boom / collapse" written?

Our output has no year, because Step 1 sums the counts over all years. To see whether the top continuations of
`stock market` fit the history of the 1929 crash, we looked up the three phrases in the Google Books Ngram Viewer
(English, 1800-2022, case-insensitive, with smoothing). The Viewer is built from the same Google Books data but
from a newer edition than our 2009 corpus, so it is only an indication, not a result of our pipeline.

- **stock market collapse:** almost absent before the 1920s, then a sharp peak around 1930, the highest of the whole
  curve (about 1.0e-7 %). Smaller peaks follow around 1987-88 (the 1987 crash) and around 2010.
- **stock market crashed:** starts around 1930 and has small peaks around 1935, 1948 and 1968. Its largest peak is
  around 2005-2008, which matches the 2008 financial crisis, not 1929.
- **stock market boom:** rises through the 1920s and is highest between about the 1930s and 1955 (peak near 1954),
  with later peaks up to about 2010.

<img src="images/ngram-stock-market-collapse.png" width="300" alt="Ngram Viewer: stock market collapse">
<img src="images/ngram-stock-market-crashed.png" width="300" alt="Ngram Viewer: stock market crashed">
<img src="images/ngram-stock-market-boom.png" width="300" alt="Ngram Viewer: stock market boom">

*Google Books Ngram Viewer, English, 1800-2022, case-insensitive, smoothing: collapse, crashed, boom (left to right).*

All three phrases hardly occur before 1920 and begin to rise around 1929-1930, so they agree with the 1929 crash.
Only "collapse" has its main peak then; "crashed" is mostly used in books about later crises. The frequent
continuations of `stock market` in our output therefore reflect several periods of the corpus, not only 1929.

The same check for the top continuation of `world war`, which is `II` in our output:

<img src="images/ngram-world-war-ii.png" width="300" alt="Ngram Viewer: world war II">

*Google Books Ngram Viewer, same settings: world war II.*

"world war II" is almost absent before about 1930, rises steeply from about 1940 and peaks around 1950
(about 1.0e-5 %), then declines slowly until about 2010. This matches the war (1939-1945) and the books
written about it in the following years, so `II` as the most likely word after `world war` is plausible.

Probabilities are small (around 1e-6) because each is the probability of the whole trigram in the corpus, not of the third word given the pair; only the order within a prefix matters here.
