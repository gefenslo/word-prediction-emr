package dsp.stripes;

import dsp.common.CountMetadata;
import dsp.common.Counters;
import dsp.common.DeletedEstimation;
import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;

/**
 * STEP 3 (stripes)
 *
 * Input : Step 1 output ("w1 w2 w3 \t r0 \t r1"); the Step 2 table is loaded in each mapper
 * Output: "w1 w2 w3 \t P"
 *
 *   P = (T01_r + T10_r) / (N * (N0_r + N1_r)),  r = r0 + r1 of the trigram (Meni's decision)
 * N is the total number of trigram instances (Step 1's N_TOTAL), passed in as the 4th argument.
 * A trigram whose r has no table row, or with N0_r + N1_r == 0, is a 0/0 case: it is skipped
 * and counted in SKIPPED_ZERO_DENOMINATOR (Meni: ignore those cases).
 *
 * STRIPES style, memory assumption (allowed for stripes): each mapper keeps the whole Step 2
 * table in memory: 4 numbers per DISTINCT r (count value), not per n-gram and never a list of
 * n-grams. Its size is bounded by the number of distinct counts, far smaller than the corpus.
 * This makes the job map-only: no shuffle and no reducer that would receive the huge group
 * of the most frequent small r (e.g. r = 1).
 */
public class Step3Probability {
    private static final String STEP2_PATH = "step2.path";

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        private long totalN;
        private final HashMap<Long, long[]> table = new HashMap<>();

        @Override
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            totalN = Long.parseLong(conf.get("N"));
            Path directory = new Path(conf.get(STEP2_PATH));
            FileSystem fs = directory.getFileSystem(conf);
            // Hadoop's own metadata and hidden files start with '_' or '.'.
            FileStatus[] files = fs.listStatus(directory,
                    p -> !p.getName().startsWith("_") && !p.getName().startsWith("."));
            for (FileStatus file : files) {
                if (file.isDirectory()) continue;
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(
                        fs.open(file.getPath()), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.isEmpty()) continue;
                        String[] fields = line.split("\t", -1);
                        if (fields.length != 5) throw new IOException("Bad Step 2 row: " + line);
                        long r;
                        try {
                            r = Long.parseLong(fields[0].trim());
                        } catch (NumberFormatException e) {
                            throw new IOException("Bad Step 2 row: " + line, e);
                        }
                        if (table.put(r, DeletedEstimation.parseRow(line.substring(line.indexOf('\t') + 1))) != null) {
                            throw new IOException("Duplicate r in Step 2 table: " + r);
                        }
                    }
                }
            }
            if (table.isEmpty()) throw new IOException("Step 2 table is empty: " + directory);
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] fields = value.toString().split("\t", -1);
            long r;
            try {
                if (fields.length != 3 || fields[0].trim().isEmpty()) throw new NumberFormatException("fields");
                long r0 = Long.parseLong(fields[1].trim());
                long r1 = Long.parseLong(fields[2].trim());
                if (r0 < 0 || r1 < 0) throw new NumberFormatException("negative count");
                r = Math.addExact(r0, r1);
            } catch (NumberFormatException e) {
                context.getCounter(Counters.MALFORMED_STEP_INPUT_LINES).increment(1);
                return;
            }
            long[] row = table.get(r);
            if (row == null || !DeletedEstimation.defined(row[DeletedEstimation.N0], row[DeletedEstimation.N1])) {
                context.getCounter(Counters.SKIPPED_ZERO_DENOMINATOR).increment(1);
                return;
            }
            double p = DeletedEstimation.probability(totalN, row[DeletedEstimation.N0],
                    row[DeletedEstimation.T01], row[DeletedEstimation.N1], row[DeletedEstimation.T10]);
            context.write(new Text(fields[0]), new Text(Double.toString(p)));
        }
    }

    public static void main(String[] args) throws Exception {
        // args: <step1 output> <step2 output> <out> <N>
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (paths.length != 4) {
            System.err.println("Usage: Step3Probability [-Dname=value ...] <step1-output> <step2-output> <output> <N>");
            System.exit(2);
            return;
        }
        long totalN;
        try {
            totalN = Long.parseLong(paths[3]);
        } catch (NumberFormatException e) {
            totalN = 0;
        }
        if (totalN <= 0) {
            System.err.println("N must be a positive integer: " + paths[3]);
            System.exit(2);
            return;
        }
        conf.set("N", Long.toString(totalN));
        conf.set(STEP2_PATH, paths[1]);
        // Only Step 1's output is the job input; the Step 2 table is read in each mapper's setup().
        Job job = Jobs.create(conf, "stripes-step3-probability", Step3Probability.class, paths[0], paths[2]);
        job.setMapperClass(Map.class);
        job.setNumReduceTasks(0);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        boolean success = job.waitForCompletion(true);
        if (success) {
            CountMetadata.writeCounters(job, paths[2]); // for the statistics report
            System.out.println("SKIPPED_ZERO_DENOMINATOR="
                    + job.getCounters().findCounter(Counters.SKIPPED_ZERO_DENOMINATOR).getValue());
            if (job.getCounters().findCounter(Counters.MALFORMED_STEP_INPUT_LINES).getValue() > 0) {
                System.err.println("Input contained malformed lines; see MALFORMED_STEP_INPUT_LINES");
                success = false;
            }
        }
        System.exit(success ? 0 : 1);
    }
}
