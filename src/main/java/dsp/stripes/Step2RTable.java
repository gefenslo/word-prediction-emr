package dsp.stripes;

import dsp.common.CountMetadata;
import dsp.common.Counters;
import dsp.common.DeletedEstimation;
import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.MapWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.IOException;
import java.util.HashMap;

/**
 * STEP 2 (stripes)
 *
 * Input : "w1 w2 w3 \t r0 \t r1"   (Step 1 output)
 * Output: "r \t N0_r \t T01_r \t N1_r \t T10_r"   (same text as the pairs version)
 *
 * Each trigram contributes in two directions:
 *   key r0 -> N0 += 1, T01 += r1
 *   key r1 -> N1 += 1, T10 += r0
 * Note r0 or r1 can be 0 (trigram seen in only one part) — those rows are kept.
 *
 * STRIPES style: the key is r and the value is a stripe {N0, T01, N1, T10}. The mapper
 * aggregates in memory (in-mapper combining) and emits one stripe per distinct r instead of
 * two records per trigram.
 * Memory: the mapper holds 4 numbers per distinct r, never a list of n-grams, and is flushed
 * whenever it reaches FLUSH_LIMIT rows, so it is bounded however large the input is.
 * Switch the Hadoop combiner off with -Duse.combiner=false. Independently switch
 * in-mapper aggregation off with -Duse.inmapper.combining=false; that mode emits
 * two singleton stripes per input trigram and keeps no cross-record state.
 */
public class Step2RTable {
    private static final int FLUSH_LIMIT = 100_000;
    private static final String[] NAMES = {"N0", "T01", "N1", "T10"};

    /** Only non-zero entries are stored, to keep stripes small. */
    private static MapWritable toStripe(long[] row) {
        MapWritable stripe = new MapWritable();
        for (int i = 0; i < 4; i++) {
            if (row[i] != 0) stripe.put(new Text(NAMES[i]), new LongWritable(row[i]));
        }
        return stripe;
    }

    /** Hadoop reuses input objects, so read the numbers out right away. */
    private static long[] merge(Iterable<MapWritable> stripes) {
        long[] total = new long[4];
        for (MapWritable stripe : stripes) {
            for (int i = 0; i < 4; i++) {
                Writable value = stripe.get(new Text(NAMES[i]));
                if (value != null) total[i] = Math.addExact(total[i], ((LongWritable) value).get());
            }
        }
        return total;
    }

    public static class Map extends Mapper<LongWritable, Text, LongWritable, MapWritable> {
        private final HashMap<Long, long[]> table = new HashMap<>();
        private boolean inMapperCombining;

        @Override
        protected void setup(Context context) {
            inMapperCombining = context.getConfiguration().getBoolean("use.inmapper.combining", true);
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] fields = value.toString().split("\t", -1);
            long r0;
            long r1;
            try {
                if (fields.length != 3) throw new NumberFormatException("expected 3 fields");
                r0 = Long.parseLong(fields[1].trim());
                r1 = Long.parseLong(fields[2].trim());
                if (r0 < 0 || r1 < 0) throw new NumberFormatException("negative count");
            } catch (NumberFormatException e) {
                context.getCounter(Counters.MALFORMED_STEP_INPUT_LINES).increment(1);
                return;
            }
            if (inMapperCombining) {
                add(r0, new long[] {1, r1, 0, 0});
                add(r1, new long[] {0, 0, 1, r0});
                if (table.size() >= FLUSH_LIMIT) flush(context);
            } else {
                context.write(new LongWritable(r0), toStripe(new long[] {1, r1, 0, 0}));
                context.write(new LongWritable(r1), toStripe(new long[] {0, 0, 1, r0}));
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            if (inMapperCombining) flush(context);
        }

        private void add(long r, long[] contribution) {
            DeletedEstimation.addInto(table.computeIfAbsent(r, k -> new long[4]), contribution);
        }

        private void flush(Context context) throws IOException, InterruptedException {
            for (java.util.Map.Entry<Long, long[]> entry : table.entrySet()) {
                context.write(new LongWritable(entry.getKey()), toStripe(entry.getValue()));
            }
            table.clear();
        }
    }

    /** Merges stripes of the same r locally; the output type matches the map output type. */
    public static class Combine extends Reducer<LongWritable, MapWritable, LongWritable, MapWritable> {
        @Override
        protected void reduce(LongWritable r, Iterable<MapWritable> values, Context context)
                throws IOException, InterruptedException {
            context.write(r, toStripe(merge(values)));
        }
    }

    public static class Reduce extends Reducer<LongWritable, MapWritable, LongWritable, Text> {
        @Override
        protected void reduce(LongWritable r, Iterable<MapWritable> values, Context context)
                throws IOException, InterruptedException {
            context.write(r, new Text(DeletedEstimation.formatRow(merge(values))));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (paths.length != 2) {
            System.err.println("Usage: Step2RTable [-Dname=value ...] <step1-output> <output>");
            System.exit(2);
            return;
        }
        Job job = Jobs.create(conf, "stripes-step2-rtable", Step2RTable.class, paths[0], paths[1]);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        if (conf.getBoolean("use.combiner", true)) {
            job.setCombinerClass(Combine.class);
        }
        job.setMapOutputKeyClass(LongWritable.class);
        job.setMapOutputValueClass(MapWritable.class);
        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(Text.class);
        boolean success = job.waitForCompletion(true);
        if (success) CountMetadata.writeCounters(job, paths[1]); // for the statistics report
        if (success && job.getCounters().findCounter(Counters.MALFORMED_STEP_INPUT_LINES).getValue() > 0) {
            System.err.println("Step 1 output contained malformed lines; see MALFORMED_STEP_INPUT_LINES");
            success = false;
        }
        System.exit(success ? 0 : 1);
    }
}
