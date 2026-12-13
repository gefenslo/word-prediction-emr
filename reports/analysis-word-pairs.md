# Analysis: next-word predictions for 10 word pairs

Source: final output of the full-corpus pairs run with the punctuation stop-word rule (7,534,030 trigrams, sorted by `w1 w2` ascending, then probability descending).
Each list is the first five lines for the prefix. Words are case-sensitive. Tokens without a letter or digit (`.`, `;`, `(`, ...) are stop words, so no trigram contains punctuation.

| Word pair | Continuations in the output | Top 5 next words (probability) | Does it make sense? (draft) |
|---|---|---|---|
| public health | 652 | `programs` (8.87e-06), `officials` (8.83e-06), `program` (5.69e-06), `education` (5.43e-06), `service` (5.27e-06) | Sensible: public health programs / officials / education / service. |
| stock market | 346 | `prices` (3.85e-06), `crashed` (2.07e-06), `boom` (1.89e-06), `collapse` (1.41e-06), `speculation` (1.24e-06) | Sensible; crashed / boom / collapse / speculation fit the history of the stock market. |
| social security | 250 | `program` (7.66e-06), `programs` (5.86e-06), `numbers` (3.71e-06), `systems` (3.4e-06), `payments` (3.36e-06) | Sensible: social security program / numbers / payments. |
| human rights | 511 | `groups` (7.88e-06), `movement` (6.38e-06), `law` (4.84e-06), `record` (3.57e-06), `policy` (3.46e-06) | Sensible: human rights groups / movement / law / record / policy. |
| high school | 1726 | `principal` (9.04e-06), `building` (8.17e-06), `dropouts` (7.34e-06), `program` (7.05e-06), `courses` (7.03e-06) | Sensible: high school principal / building / dropouts / courses. |
| blood pressure | 748 | `readings` (9.06e-06), `falls` (5.72e-06), `rises` (5.02e-06), `monitoring` (4.31e-06), `measurements` (3.88e-06) | Sensible: medical usage (readings, falls, rises, monitoring, measurements). |
| air force | 302 | `base` (2.81e-06), `officer` (1.92e-06), `officers` (1.7e-06), `personnel` (1.62e-06), `units` (1.29e-06) | Sensible: air force base / officer(s) / personnel / units. |
| supreme court | 157 | `shall` (4.11e-06), `justice` (2.55e-06), `held` (2.21e-06), `judges` (2.02e-06), `justices` (1.82e-06) | Mostly sensible: justice, held, judges, justices fit; "shall" probably comes from legal texts (e.g. "the Supreme Court shall ..."). |
| White House | 1386 | `Office` (8.64e-06), `conference` (3.98e-06), `lawn` (3.97e-06), `Press` (3.71e-06), `grounds` (2.84e-06) | Sensible: White House Office / conference / lawn / Press / grounds. Case-sensitive: "white house" is a different pair. |
| world war | 64 | `II` (9.01e-07), `broke` (5.24e-07), `began` (3.48e-07), `came` (2.8e-07), `brought` (2.57e-07) | Sensible: "world war II", "world war broke out / began / came". Few continuations (64) because the corpus is mostly capitalised "World War". |

**Comparison with the first full run (old stop-word list, punctuation allowed):** there, punctuation tokens made up part of the top 5 for 9 of the 10 pairs (all except `public health`) (`world war` had a `.` first and "II" only fifth; `blood pressure` had `)` first). With the punctuation rule every top-5 list consists of words, and the results are clearly more meaningful (for example `world war II` is now first, `high school principal` replaced `high school class`).

Probabilities are small (around 1e-6) because each is the probability of the whole trigram in the corpus, not of the third word given the pair; only the order within a prefix matters here.
