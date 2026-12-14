# Statistics and analysis (full-corpus runs)

Both parts use the two full-corpus runs of 13 Dec 2026 (pairs and stripes, whole corpus of 1,823 splits, 9 instances,
16 reducers, combiner on, final stop-word rule). Step times, filtering counters and the smaller test runs are in
[run-results.md](run-results.md).

## Part 1: statistics (map to reduce, pairs vs stripes)

The numbers are Hadoop job counters of the full runs (`_COUNTERS.tsv`): records and bytes the mappers emit
(`map output`), the bytes that cross the network to the reducers (`reduce shuffle bytes`, compressed) and the number
of distinct keys the reducers receive (`reduce input groups`).

| Step | Counter | Pairs | Stripes |
|---|---|---|---|
| 1 | map output records | 297,167,237 | 297,167,237 |
| 1 | map output bytes | 7,466,304,478 | 9,546,475,137 |
| 1 | combine output records | 7,541,095 | 6,897,555 |
| 1 | reduce shuffle bytes | 186,262,500 | 203,319,381 |
| 1 | reduce input groups (keys) | 7,541,053 | 2,740,199 |
| 2 | map output records | 15,082,106 | 65,249 |
| 2 | map output bytes | 258,932,506 | 3,488,714 |
| 2 | combine output records | 65,342 | 65,249 |
| 2 | reduce shuffle bytes | 952,493 | 1,110,394 |
| 2 | reduce input groups (keys) | 12,722 | 12,722 |
| 3 | map input records | 7,553,775 (Step 1 + table rows) | 7,541,053 (Step 1 only) |
| 3 | reduce shuffle bytes | 141,984,283 | none (map-only) |
| 3 | reduce input groups (keys) | 18,055 | none (map-only) |
| 4 | map output records / bytes | 7,534,030 / 382,274,125 | 7,534,030 / 382,274,125 |
| 4 | reduce shuffle bytes | 157,809,308 | 191,373,182 |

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
- **Without the Hadoop combiner.** The full-corpus runs used the combiner (a full run without it would cost about two
  more hours of a 9-instance cluster each). The comparison with and without the combiner is therefore measured on
  a sample, in Part 1b.

## Part 1b: with and without the Hadoop combiner (20-split sample)

Four EMR runs on the same input: 20 evenly spaced splits of the corpus (about 1.1%), 1 master + 4 core nodes,
8 reducers, final stop-word rule, 13 Dec 2026. This comparison switches the Hadoop
combiners of Steps 1 and 2 on/off. Stripes Step 2's in-mapper aggregation stays ON
in every historical run. Thus "no combiner" does not mean "no local aggregation".
The new `--no-local-aggregation` option disables both mechanisms; no EMR
measurement of that new mode is claimed here. If comparing all forms of local
aggregation is required, collect its counters separately on the same input.
 All four runs
wrote byte-identical final output (86,833 probabilities, `N_TOTAL = 16,765,010`), so aggregation changes the cost, not
the result. Steps 3 and 4 have no combiner, so their counters are the same with and without it.

| Step | Counter | Pairs, no combiner | Pairs, combiner | Stripes, no combiner | Stripes, combiner |
|---|---|---|---|---|---|
| 1 | map output records | 3,443,565 | 3,443,565 | 3,443,565 | 3,443,565 |
| 1 | map output bytes | 86,380,333 | 86,380,333 | 110,485,288 | 110,485,288 |
| 1 | records reaching the reducers | 3,443,565 | 87,936 | 3,443,565 | 80,167 |
| 1 | reduce shuffle bytes | 15,017,923 | 2,060,437 | 15,587,214 | 2,265,712 |
| 1 | distinct keys (reduce input groups) | 87,936 | 87,936 | 74,976 | 74,976 |
| 2 | map output records | 175,872 | 175,872 | 6,829 | 6,829 |
| 2 | map output bytes | 3,020,044 | 3,020,044 | 363,097 | 363,097 |
| 2 | records reaching the reducers | 175,872 | 6,839 | 6,829 | 6,829 |
| 2 | reduce shuffle bytes | 845,238 | 95,971 | 120,158 | 120,158 |
| 2 | distinct keys | 2,083 | 2,083 | 2,083 | 2,083 |
| 3 | reduce shuffle bytes | 1,891,657 | 1,891,657 | none (map-only) | none (map-only) |
| 3 | distinct keys | 2,937 | 2,937 | none | none |
| 4 | map output records / bytes | 86,833 / 4,399,108 | 86,833 / 4,399,108 | 86,833 / 4,399,108 | 86,833 / 4,399,108 |
| 4 | reduce shuffle bytes | 2,289,052 | 2,289,052 | 2,736,796 | 2,736,796 |

**Reading the table**

- **Step 1, the combiner matters a lot.** Without it every one of the 3.4 million map output records crosses the
  network; with it only 87,936 (pairs) or 80,167 (stripes) do, a reduction of 39 to 43 times in records and of about 7
  times in shuffle bytes (15.0 MB to 2.1 MB in pairs, 15.6 MB to 2.3 MB in stripes). The map output itself is
  unchanged, because the combiner runs after the mapper has emitted it.
- **Step 1, pairs vs stripes.** Without a combiner the two styles ship about the same bytes (15.0 vs 15.6 MB). Stripes
  has 15% fewer keys (74,976 vs 87,936, one per `w1 w2` instead of one per trigram) but a 28% larger map output
  (110 MB vs 86 MB), the same ratio as on the full corpus.
- **Step 2, pairs:** the combiner cuts the records reaching the reducers from 175,872 to 6,839 (26 times) and the
  shuffle from 845 KB to 96 KB.
- **Step 2, stripes: no difference.** The stripes mapper already aggregates in memory (in-mapper combining), so it
  emits only 6,829 records, and the combiner has nothing left to merge: 6,829 records in and out. The in-mapper
  aggregation gives the benefit of a combiner without depending on Hadoop to run one, and it is why the stripes Step 2
  with the combiner turned off is as cheap as pairs with it on.
- **Step 3:** pairs has to shuffle 1.9 MB to join the trigrams with the table; stripes has no shuffle.
- **Step 4** is the same job in both styles (same records and map output bytes); the shuffle bytes differ only through
  the way the input is split into files.
- **Sample, not full corpus.** These are 1.1% of the corpus, so absolute numbers are about 85 times smaller than in
  Part 1. The ratios are what carry over: the combiner cut Step 1's records by 39 times on this sample (3,443,565 to
  87,936) and by 39 times on the full corpus too (297,167,237 to 7,541,095, in Part 1), so the sample is
  representative for this saving. The full-corpus no-combiner shuffle was not measured.

**Step times** (EMR console, one run each; differences of a few seconds are noise, and the cluster start-up varies):

| Step | Pairs, no combiner | Pairs, combiner | Stripes, no combiner | Stripes, combiner |
|---|---|---|---|---|
| 1 count | 2:45 | 2:51 | 3:02 | 4:13 |
| 2 r table | 1:10 | 1:04 | 1:00 | 1:00 |
| 3 probability | 1:16 | 1:16 | 0:46 | 0:42 |
| 4 sort | 1:20 | 1:05 | 1:04 | 1:00 |
| total | about 6:30 | about 6:15 | about 5:50 | about 6:55 |

The combiner does not make these small runs faster: Step 1 took about the same with and without it. At this size the
job is dominated by start-up, and the saving in shuffle bytes (13 MB) is too small to show in the time. The
with/without-combiner comparison of Step 1 on other sample inputs by Shilat is in
[step1-local-statistics.md](step1-local-statistics.md) and [step1-emr-statistics.md](step1-emr-statistics.md).

## Part 2: analysis (next-word predictions for 10 word pairs)

Source: final output of the full-corpus pairs run with the punctuation stop-word rule (7,534,030 trigrams, sorted by `w1 w2` ascending, then probability descending).
The stripes run on the same input gives byte-identical output, so the lists are the same for both styles.
Each list is the first five lines for the prefix. Words are case-sensitive. Tokens without a letter or digit (`.`, `;`, `(`, ...) are stop words, so no trigram contains a punctuation-only token. Words containing letters and punctuation, such as possessives, are still permitted.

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

## Original evidence and complete metric export

The tables above are the previously reported run figures; the source counter
files and full-output hashes are not reproduced as independently verified facts
in this repository. Do not infer missing metrics from other counters. In
particular, `COMBINE_OUTPUT_RECORDS` is not a universal replacement for
`REDUCE_INPUT_RECORDS` across multi-map spills and merges.

Run `scripts/collect-evidence.ps1` and `scripts/verify-results.py` as documented
in the README. The generated `verified-statistics.md` includes MAP_OUTPUT_RECORDS,
MAP_OUTPUT_BYTES, REDUCE_INPUT_RECORDS, REDUCE_SHUFFLE_BYTES and
REDUCE_INPUT_GROUPS for every applicable stage. Step 3 stripes is map-only;
its reducer metrics are N/A. Preserve that export, the counter files and the
validation JSON with the final submission. The verifier also exports the actual
top-five probabilities at full precision for comparison with the rounded table.
