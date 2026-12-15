package dsp.common;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Job;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;

/** Metadata names start with '_' so Hadoop excludes them from later data inputs. */
public final class CountMetadata {
    public static final String TOTAL_FILE = "_N_TOTAL";
    public static final String COUNTERS_FILE = "_COUNTERS.tsv";

    private CountMetadata() {}

    /** Called only by the driver after Step 1 succeeds, never by a task/combiner. */
    public static long write(Job job, String outputDirectory) throws IOException {
        if (!job.isSuccessful()) throw new IOException("Cannot save metadata for a failed job");
        long total = job.getCounters().findCounter(Counters.N_TOTAL).getValue();
        if (total < 0) throw new IOException("N_TOTAL must not be negative");
        Path output = new Path(outputDirectory);
        FileSystem fs = output.getFileSystem(job.getConfiguration());
        try (BufferedWriter writer = writer(fs, new Path(output, TOTAL_FILE))) {
            writer.write(Long.toString(total));
            writer.newLine();
        }
        writeCounters(job, outputDirectory);
        return total;
    }

    /**
     * Saves all Hadoop counters of a successful job as _COUNTERS.tsv in its output directory
     * (for the statistics report). Used by every step; only Step 1 also writes _N_TOTAL.
     */
    public static void writeCounters(Job job, String outputDirectory) throws IOException {
        if (!job.isSuccessful()) throw new IOException("Cannot save counters for a failed job");
        Path output = new Path(outputDirectory);
        FileSystem fs = output.getFileSystem(job.getConfiguration());
        try (BufferedWriter writer = writer(fs, new Path(output, COUNTERS_FILE))) {
            writer.write("group\tcounter\tvalue");
            writer.newLine();
            for (CounterGroup group : job.getCounters()) {
                for (Counter counter : group) {
                    writer.write(group.getName() + "\t" + counter.getName() + "\t"
                            + counter.getValue());
                    writer.newLine();
                }
            }
        }
    }

    private static BufferedWriter writer(FileSystem fs, Path path) throws IOException {
        FSDataOutputStream stream = fs.create(path, false);
        return new BufferedWriter(new OutputStreamWriter(stream, StandardCharsets.UTF_8));
    }

    public static long read(Configuration conf, String step1Directory) throws IOException {
        Path path = new Path(new Path(step1Directory), TOTAL_FILE);
        FileSystem fs = path.getFileSystem(conf);
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                fs.open(path), StandardCharsets.UTF_8))) {
            String line = reader.readLine();
            if (line == null || reader.readLine() != null) {
                throw new IOException("Expected one integer in " + path);
            }
            try {
                long total = Long.parseLong(line.trim());
                if (total < 0) throw new NumberFormatException("negative total");
                return total;
            } catch (NumberFormatException e) {
                throw new IOException("Invalid N_TOTAL in " + path, e);
            }
        }
    }
}
