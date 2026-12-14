# Validation

## Final output

The attached probabilities come from the full-corpus Stripes EMR run of 13 Dec 2026.
They were sorted locally on 14 Dec using Step 4 with 16 reducers. Read `part-r-*` files in filename order.
The concatenated bytes match the full-corpus output recorded in the run results.

| Check | Result |
|---|---|
| Records | 7,534,030 |
| N_TOTAL | 1,429,247,979 |
| Parts | 16 |
| Global order | Prefix ascending, probability descending, third word ascending for ties |
| Uniqueness | Every trigram checked; no duplicates |
| Probability range | All finite and in [0, 1] |
| Largest part | 628,975 records; 8.35% of the output |
| Total data bytes | 322,001,885 |
| Concatenated MD5 | `df14272742bd55e4d6488ee0a8966a5f` |
| Concatenated SHA-256 | `f03b20f1ddd850bb7ef71a45a74afc0f8b5c510312d40aab4e7cb93a5ff1433c` |

The hashes, per-part record counts, sizes and SHA-256 values are in
[final-output-validation.json](final-output-validation.json).
The ten top-five lists in the analysis report match the attached output, including their counts and probabilities.

## Local checks

- Maven package passed (Java 21 compiler, source/target 8; the project POM targets Java 8).
- The hand-verified example passed for Pairs and Stripes, with local aggregation on/off.
- The complete local pipeline produced identical output in all four configurations.
- UTF-8 paths containing Hebrew were checked with Java and ProbabilityStep metadata access.
- Multi-reducer sorting matched an independent Python reference on tied probabilities, empty input,
  50,800 records in highly unequal shards, and 20,000 gzip-compressed records.
- On the unequal-shard fixture, the largest of eight output parts held 14.7% of records.

The local script uses `LC_ALL=C.UTF-8`. Git attributes keep shell scripts and TSV fixtures in LF format.
Step 4 retains at most 10,000 sampled prefixes and samples up to 512 lines in each of 64 byte-spaced windows.
Compressed inputs use valid Hadoop splits. Sampling affects balance; the range partitioner guarantees global order.
The memory assumptions for Stripes Step 3 are documented in the README and statistics report.

## Measurement scope

`output/counters/` contains the four Stripes EMR counter files supporting the cloud run report.
The local Step 4 counters are separate:
[output/local-validation/step4-COUNTERS.tsv](../output/local-validation/step4-COUNTERS.tsv).
The local sort used Hadoop 2.10.2, local filesystem, 16 reducers, a 1 GiB JVM heap and map-output compression.
Its counters and observed partition balance describe this local run, not a future EMR execution.

Full-corpus Pairs/Stripes equality is recorded in the authors' run report. The standalone ZIP contains one full
output and its cloud counters. To independently compare another run, download its complete `final/part-r-*`
files and execute:

```bash
python3 scripts/verify-output.py --compare-final /path/to/downloaded-pairs-final
```

The comparison ignores part boundaries and checks the concatenated SHA-256. The comparison directory needs
all data part files; metadata is optional. No new cluster is needed.

## Reproduce

From the project root, in Linux or WSL with Java, Maven and Python 3:

```bash
mvn package
bash scripts/run-local.sh example
bash scripts/run-local.sh chain
python3 scripts/test-sort.py
python3 scripts/verify-output.py
```

The local script generates the platform-specific `target/classpath.txt`. To run the sort separately, choose
a new output directory:

```bash
java -Xmx1g -cp "target/classes:$(cat target/classpath.txt)" dsp.sort.Step4Sort \
  -Dmapreduce.framework.name=local -Dfs.defaultFS=file:/// \
  -Dsort.reducers=16 -Dmapreduce.map.output.compress=true \
  output/final out/sort-validation
```
