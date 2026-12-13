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
  bytes (a stripe carries the third words as strings) and its shuffle is about 9% larger. Probably most `w1 w2`
  prefixes have only a few third words, so grouping saves little (not measured).
- **Step 2.** In-mapper aggregation keeps the stripes mappers' output at 65,249 records instead of 15 million (and
  3.5 MB instead of 259 MB). The shuffle is about the same size, because the pairs combiner already reduces its
  records to 65,342.
- **Step 3.** Stripes needs no shuffle: every mapper holds the 12,722-row r table. Pairs shuffles 142 MB to join the
  trigrams with the table.
- **Step 4** is the same job in both styles, with the same records and map output bytes. The shuffle bytes differ
  (compressed size), probably because the input is split into files differently; it says nothing about pairs vs stripes.
- **Without local aggregation.** Full-corpus runs with the combiner turned off were not done (cost). The comparison
  with and without the combiner, for Step 1 on sample inputs, is in
  [step1-local-statistics.md](step1-local-statistics.md) and [step1-emr-statistics.md](step1-emr-statistics.md).

## Part 2: analysis (next-word predictions for 10 word pairs)

Source: final output of the full-corpus pairs run with the punctuation stop-word rule (7,534,030 trigrams, sorted by `w1 w2` ascending, then probability descending).
The stripes run on the same input gives byte-identical output, so the lists are the same for both styles.
Each list is the first five lines for the prefix. Words are case-sensitive. Tokens without a letter or digit (`.`, `;`, `(`, ...) are stop words, so no trigram contains punctuation.

| Word pair | Continuations in the output | Top 5 next words (probability) | Does it make sense? (draft) |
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
