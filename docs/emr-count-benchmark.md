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
