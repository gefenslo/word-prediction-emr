# Step 1 local statistics

These measurements validate counter collection for the counting stage on the
small repository sample. They are local WSL results, not EMR measurements or
the final whole-corpus statistics report.

## Setup

- Input: `sample/sample-3gram.txt`, with the bundled English stop-word list.
- Runtime: WSL2, OpenJDK 21.0.7, Hadoop client 2.10.2 in local mode.
- One reducer in every run; plain-text input; default `split.seed=0`.
- Code: `pipeline-launcher` commit `fe198f5`.
- Four runs: pairs/stripes, each with `use.combiner=false` and `true`.
- Source of each measurement: the run's `_COUNTERS.tsv` file, saved after its
  MapReduce job completed successfully. Values below were copied from those
  counters; byte values are not estimates from the final text output.

## Results

| Style | Combiner | Reducer input records | Shuffle bytes | Distinct intermediate keys | N_TOTAL |
| --- | --- | ---: | ---: | ---: | ---: |
| pairs | off | 10 | 262 | 5 | 43 |
| pairs | on | 5 | 135 | 5 | 43 |
| stripes | off | 10 | 332 | 2 | 43 |
| stripes | on | 2 | 109 | 2 | 43 |

The main columns come from `REDUCE_INPUT_RECORDS`, `REDUCE_SHUFFLE_BYTES`,
`REDUCE_INPUT_GROUPS`, and the application's `N_TOTAL` counter respectively.
For these Step 1 implementations, default full-key grouping makes
`REDUCE_INPUT_GROUPS` the number of distinct intermediate keys.

Supporting counters distinguish mapper emissions from the aggregated input
ultimately consumed by the reducers:

| Style | Combiner | MAP_OUTPUT_RECORDS | MAP_OUTPUT_BYTES | MAP_OUTPUT_MATERIALIZED_BYTES | COMBINE_INPUT_RECORDS | COMBINE_OUTPUT_RECORDS |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| pairs | off | 10 | 236 | 262 | 0 | 0 |
| pairs | on | 10 | 236 | 135 | 10 | 5 |
| stripes | off | 10 | 306 | 332 | 0 | 0 |
| stripes | on | 10 | 306 | 109 | 10 | 2 |

`MAP_OUTPUT_RECORDS` and `MAP_OUTPUT_BYTES` describe the mapper's emitted
records before combining. They therefore remain unchanged when toggling the
combiner within each style. The materialized-map and shuffle byte counters
include the serialized shuffle representation and its framing, rather than
only the human-readable contents of the final output. Their values happen to
be equal in these local runs; that equality is not a general requirement.
Local shuffle bytes do not measure physical network traffic between machines.

## Interpretation

- Pairs combining reduced reducer input records from 10 to 5 (50.0%) and
  shuffle bytes from 262 to 135 (48.5%).
- Stripes combining reduced reducer input records from 10 to 2 (80.0%) and
  shuffle bytes from 332 to 109 (67.2%).
- With combining enabled, stripes used 109 shuffle bytes versus 135 for pairs,
  a 19.3% reduction on this sample.
- Without combining, stripes used 332 bytes versus 262 for pairs, 26.7% more.
  This is consistent with the additional serialization overhead of this
  implementation's singleton `MapWritable` stripes. Smaller key counts alone
  do not establish a byte advantage.
- Pairs uses the complete trigram as the intermediate key, giving five keys.
  Stripes uses the first two words, giving two keys: `black coffee` and
  `working table`. Each stripe can contain several third words.
- All runs preserved `N_TOTAL=43`. This counts retained trigram instances,
  including each input row's frequency. It is distinct from the 10 mapper
  records and the five distinct output trigrams in the sample.

The enabled runs' `COMBINE_INPUT_RECORDS` and `COMBINE_OUTPUT_RECORDS` confirm
that combining actually occurred in these runs. Correctness must still hold
when Hadoop does not invoke a configured combiner.

## Reproduction

From the repository root in WSL, after building the project and creating the
Linux dependency classpath file:

```bash
for style in pairs stripes; do
  for agg in true false; do
    java -cp "target/classes:$(cat target/classpath.txt)" \
      "dsp.${style}.Step1Count" \
      -Dinput.format=text \
      -Dmapreduce.framework.name=local \
      -Dfs.defaultFS=file:/// \
      -Dmapreduce.job.reduces=1 \
      -Duse.combiner="$agg" \
      sample/sample-3gram.txt "out/stats-${style}-${agg}" || break 2
  done
done
```

Hadoop requires each output directory to be new. Use a fresh output prefix
when reproducing these measurements after the original directories exist.

The measured counter files are:

- `out/stats-pairs-false/_COUNTERS.tsv`
- `out/stats-pairs-true/_COUNTERS.tsv`
- `out/stats-stripes-false/_COUNTERS.tsv`
- `out/stats-stripes-true/_COUNTERS.tsv`

Counter names match the [Hadoop 2.10.2 TaskCounter API](https://hadoop.apache.org/docs/r2.10.2/api/org/apache/hadoop/mapreduce/TaskCounter.html).

## Final report work remaining

Collect the same counters for the EMR experiments and relevant MapReduce jobs
after integrating the probability stages. Record the input snapshot, split
rule, reducer counts, compression settings and aggregation configuration.
Use task-level or history data where an exact mapper-side transfer count is
needed: reducer-side merge/combining on larger runs can change the number of
records ultimately consumed by reducers. Keep raw pre-combine bytes and
serialized shuffle bytes separate. Do not extrapolate performance, runtime,
network use or monetary costs from this tiny local sample.
