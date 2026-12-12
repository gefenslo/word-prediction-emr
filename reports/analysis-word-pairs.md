# Analysis: next-word predictions for 10 word pairs

Source: final output of the full-corpus pairs run (34,793,243 trigrams, sorted by `w1 w2` ascending, then probability descending).
Each list is the first five lines for the prefix. Words are case-sensitive, and punctuation marks count as words in this corpus.

| Word pair | Continuations in the output | Top 5 next words (probability) | Does it make sense? (draft) |
|---|---|---|---|
| public health | 675 | `nurses` (1.66e-06), `problem` (1.63e-06), `officials` (1.29e-06), `work` (1.22e-06), `agencies` (1.14e-06) | Sensible: public health nurses / officials / agencies. |
| stock market | 358 | `crash` (2.04e-06), `crashed` (2.91e-07), `prices` (2.87e-07), `boom` (2.11e-07), `?` (1.73e-07) | Sensible; "crash" first reflects the 1929 crash, and "crashed" also appears. |
| social security | 268 | `benefits` (2.19e-06), `.` (2e-06), `number` (1.91e-06), `taxes` (8.63e-07), `program` (7.89e-07) | Sensible: social security benefits / number / taxes / program. |
| human rights | 529 | `abuses` (1.9e-06), `groups` (8.48e-07), `organizations` (7.91e-07), `issues` (7.75e-07), `;` (7.65e-07) | Sensible: human rights abuses / groups / organizations / issues. |
| high school | 1760 | `class` (3.28e-06), `level` (2e-06), `boys` (1.98e-06), `(` (1.81e-06), `seniors` (1.61e-06) | Mostly sensible (class, level, boys, seniors); one punctuation token. |
| blood pressure | 772 | `)` (1.42e-06), `cuff` (1.26e-06), `;` (1.24e-06), `control` (1.11e-06), `readings` (8.85e-07) | Medical terms make sense (cuff, control, readings); two punctuation tokens. |
| air force | 314 | `base` (2.72e-07), `officer` (2.15e-07), `officers` (1.84e-07), `personnel` (1.54e-07), `)` (1.39e-07) | Sensible: air force base / officer(s) / personnel. |
| supreme court | 169 | `shall` (5.07e-07), `;` (3.65e-07), `held` (3.01e-07), `justice` (2.31e-07), `judges` (2.1e-07) | Mixed: justice, judges, held fit; "shall" probably comes from legal texts. |
| White House | 1409 | `Conference` (3.51e-06), `staff` (2.48e-06), `(` (1.13e-06), `—` (9.29e-07), `press` (8.5e-07) | Sensible (Conference, staff, press). Case-sensitive: "white house" is a different pair. |
| world war | 76 | `.` (4.15e-06), `;` (1.72e-07), `?` (1.16e-07), `—` (1.14e-07), `II` (9.52e-08) | Mostly punctuation; "II" is only fifth. |

Probabilities are small (around 1e-6 to 1e-7) because each is the probability of the whole trigram in the corpus, not of the third word given the pair; only the order within a prefix matters here.
