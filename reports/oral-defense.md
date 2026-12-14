# Oral defense preparation

## Explain the problem in one minute

We build a next-word knowledge base from the English Google Books trigram
corpus. The final file contains a trigram and its estimated whole-trigram
probability. For each two-word prefix, predictions are listed from highest
to lowest probability. We implement the pipeline in pairs and stripes styles
and measure intermediate records, bytes and distinct keys.

The input is a block-LZO-compressed SequenceFile with LongWritable/Text
key/value types. Each text value includes the trigram, year and count. There
are multiple yearly records for a trigram, so Step 1 aggregates across years.
The source is one S3 object, not a directory of text files.

## Four stages and their contracts

1. Step 1 filters stop words and punctuation-only tokens, hashes each raw
   yearly record into part 0 or 1, and sums two counts per trigram. Output:
   `trigram<TAB>r0<TAB>r1`. N is the sum of retained instance counts, not lines
   or distinct trigrams. The combiner must never increment N.
2. Step 2 constructs a table for each single-part count r. A trigram with
   (r0,r1) contributes `(N0+=1,T01+=r1)` to key r0 and
   `(N1+=1,T10+=r0)` to key r1. Zero-count rows are included.
3. Step 3 looks up the selected r=r0+r1 and computes
   `(T01+T10)/(N*(N0+N1))`. Missing/zero denominators are omitted under the
   recorded clarification and counted. A zero numerator with a defined
   denominator is retained as P=0. N arrives from `_N_TOTAL` through
   ProbabilityStep, including its generic Hadoop options.
4. Step 4 orders by prefix ascending, P descending and third word ascending
   for ties. Range partitioning keeps a prefix together. Concatenating
   part-r files by filename gives global order; concatenating arbitrary
   download order is not sufficient.

These probabilities estimate whole-trigram mass. They need not sum to one
within a particular prefix. Do not add normalization merely to make the
reported total look like one; explain the selected formula and skipped cases.

## Pairs versus stripes

- Step 1 pairs: full trigram -> two counts. The reducer streams values and
  stores only two totals. Stripes: prefix -> map from third word to two counts;
  the reducer holds one prefix's stripe, not the entire corpus.
- Step 2 pairs emits two small contributions per trigram and streams their
  sum. Stripes can combine four-number rows inside the mapper, with periodic
  flushing. Disabling Hadoop's combiner does not by itself disable this table.
- Step 3 pairs joins table and trigram rows by r with a tag in the sort key;
  a grouping comparator ignores the tag and a partitioner keeps one r on one
  reducer. The table row arrives first; trigrams stream past it.
- Step 3 stripes loads only four aggregates per distinct r and is map-only.
  This is not the forbidden r-to-list-of-trigrams structure. Be ready to
  explain the assumption, actual row count and memory overhead.

## Design decisions to defend

- The split hash is SHA-256(seed + NUL + raw UTF-8 record); retries and both
  styles assign the same record to the same part. All instances in one
  yearly row go together. Equal halves by instance count are not guaranteed.
- Counts use long and exact addition; probabilities use double. Scientific
  notation is valid numeric output and Step 4 parses it.
- Combiner sums are associative and preserve the map output types. Hadoop
  may run a combiner zero, one or multiple times, so correctness cannot
  depend on it running.
- Metadata files start with underscore so subsequent Hadoop inputs ignore
  them. Each run gets a new S3 prefix to avoid overwriting another run.
- `--dry-run` constructs a plan without creating a cluster. Submission is
  explicit; keep-alive and termination protection are disabled. Still verify
  termination instead of relying on closing a browser window.
- The final stop-word extension rejects tokens with no letter or digit. It
  does not reject words such as possessives just because they contain a mark.
- The malformed diagnostic found one/two-word entries in its sample. Do not
  generalize sample observations as proof about every rejected corpus row.

## Know the scale and the limits of the evidence

The final report records N=1,429,247,979, 7,541,053 retained trigram types,
12,722 r-table rows, 7,023 undefined cases and 7,534,030 final rows for both
styles. These are reported cloud results; use the verification receipt to
show that the supplied counters and output support them.

Full-corpus comparison used local aggregation enabled. Historical on/off
comparisons used 20/1,823 splits (~1.1%) and switched only Hadoop combiners.
The new no-local-aggregation mode switches both mechanisms. Never label old
Stripes measurements as measurements of the new mode.

MAP_OUTPUT_RECORDS/BYTES are measured before combining. REDUCE_INPUT_RECORDS
counts what reducers consume, REDUCE_INPUT_GROUPS counts groups according
to that job's grouping comparator, and REDUCE_SHUFFLE_BYTES is intermediate
shuffle data rather than final text size. Step 3 stripes has no reducer, so
reducer counters are N/A. Fewer bytes in one small test do not prove faster
whole-corpus execution.

## Practice questions

1. Trace one yearly row through filtering, split assignment and all four stages.
2. For a trigram with r0=2,r1=1, write both Step 2 contributions. Which r does
   Step 3 use, and what happens if that row is absent?
3. Explain why N is not MAP_INPUT_RECORDS and why incrementing it in a combiner
   would produce wrong results.
4. Why must the Step 3 partitioner and grouping comparator both ignore the tag?
5. What does each style keep in memory? Why does increasing the corpus not
   require storing every trigram in a pairs reducer?
6. What changes between default, no-combiner and no-local-aggregation modes?
7. How can several reducers still produce globally sorted output?
8. Why can two correct final outputs have different individual file boundaries?
9. How did we validate the assignment's hand example rather than just comparing
   two implementations that might share the same error?
10. Show one of the ten prediction prefixes and explain why the top five are
    plausible. Distinguish our output from the newer Ngram Viewer edition.
11. Which results are whole-corpus measurements and which are sampled?
12. What is in the final archive, what evidence proves its version, and how
    could an examiner reproduce or inspect it without our live lab session?
