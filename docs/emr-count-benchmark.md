# EMR counting benchmark

The `count-benchmark` launcher mode runs only Step 1, in four sequential EMR
steps: pairs without/with combiner, then stripes without/with combiner. It does
not call the probability stages or Step 4, and can be used before they are
integrated. Each configuration gets a separate output directory under a fresh
run ID. Every successful counting job writes its data, `_N_TOTAL` and
`_COUNTERS.tsv` to S3.

## Build and stage

Build the jar and dependency classpath for the operating system that will run
the launcher. On Windows PowerShell:

```powershell
mvn package org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath "-Dmdep.includeScope=compile" "-Dmdep.outputFile=target/classpath-windows.txt"
```

Upload `target/dsp-ass2-1.0.jar` to `s3://YOUR-BUCKET/jars/dsp-ass2-1.0.jar`
and the unmodified `sample/sample-3gram.txt` to
`s3://YOUR-BUCKET/input/sample-3gram.txt`.

## Inspect the plan

```powershell
java -cp "target/classes;$(Get-Content target/classpath-windows.txt -Raw)" dsp.Launcher count-benchmark s3://YOUR-BUCKET --input s3://YOUR-BUCKET/input/sample-3gram.txt --input-format text --subnet-id YOUR-SUBNET-ID --dry-run
```

Use a real bucket and subnet in `us-east-1`. Inspect all four main classes,
arguments and S3 output directories. Benchmark mode requires an explicit input
path; it never silently selects the full corpus. The corpus split seed is `0`
and the reducer count is `1` for every configuration. If you provide your own
sequence-file input instead, select `--input-format sequence`.

Dry run is the default. It does not construct an AWS client or submit a cluster.

## Check the real corpus with bounded input

The assignment corpus is one S3 object named `3gram/data`, without a trailing
slash. Its observed size is 122,328,606,063 bytes. Its inspected header is a
version 6 SequenceFile with `LongWritable` keys, `Text` values, and block
compression using `com.hadoop.compression.lzo.LzoCodec`. A byte-range download
of its header identifies the format; a truncated compressed file is not a
usable sample. Validate the LZO reader on EMR before processing the full corpus.

```powershell
$launcherClasspath = ".\target\classes;" + (Get-Content ".\target\classpath-windows.txt" -Raw -Encoding UTF8).Trim()
java -cp $launcherClasspath dsp.Launcher count-benchmark s3://YOUR-BUCKET --input s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data --input-format sequence --subnet-id YOUR-SUBNET-ID --sample-records 1000 --sample-splits 1 --dry-run
```

Both sample options must be positive and supplied together. The driver keeps
only the first requested number of Hadoop input splits, and each task's record
reader stops after the requested number of source records, including records
later discarded by parsing or filtering. With the options above, each of the
four configurations receives at most 1,000 records from one split. The limits
are passed to all four Step 1 jobs and printed in the dry-run plan. They also
work for the full pipeline modes, where they apply only to Step 1.

The reader still uses Hadoop's standard text or SequenceFile reader. Codec
buffers and compressed blocks can fetch more bytes than the returned records
need; the options bound source record counts and task counts, not exact S3
transfer bytes. No sample options means normal, unrestricted input processing.
For direct Step 1 calls, the equivalent properties are
`-Dsample.record.limit=1000 -Dsample.split.limit=1`.

Inspect `_COUNTERS.tsv`: `MAP_INPUT_RECORDS` must be at most the product of the
two limits. `MALFORMED_INPUT_LINES`, `NON_POSITIVE_INPUT_LINES` and
`STOP_WORD_INPUT_LINES` diagnose records discarded by each filter; counters
that never increment may be absent. Compare the four outputs and `_N_TOTAL`
values. Do not expect the hand-written sample's `N_TOTAL=43` on this input.
This prefix is a format check, not a random or representative corpus sample,
and its counts must not be reported as full-corpus statistics.

## Run and collect results

Replacing `--dry-run` with `--submit` launches one EMR cluster with a primary
and one core node. Defaults are EMR 5.36.2, Hadoop, and two `m4.large` instances;
`--instance-type` can select another supported and permitted x86 instance type.
The account must allow the requested EMR version/type and passing its existing
`EMR_DefaultRole` and `EMR_EC2_DefaultRole`. The credentials/profile, selected
subnet and S3 permissions must also work for the cluster.

Submission starts billable EMR/EC2 resources. The request disables keep-alive
and termination protection, runs the four steps sequentially, and requests
cluster termination if a step fails. Monitor the cluster until it reaches a
terminal state rather than assuming shutdown has completed.

Save the printed cluster ID, `OUTPUT_ROOT` and `LOG_ROOT`. Once all four steps
succeed, download their `_N_TOTAL`, `_COUNTERS.tsv` and `part-r-*` files. For the
repository sample, verify `N_TOTAL=43`, five output trigrams and identical
sorted data from all four configurations before interpreting the counters.

Small sample results check cloud execution and counter collection, not the
full-corpus probability system. Keep them separate from local results and from
the final benchmark on the assignment corpus. The full `pairs`/`stripes`
launcher modes still require integration of all four pipeline implementations.
