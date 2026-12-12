package dsp.pairs;

import dsp.common.CountMetadata;
import dsp.common.Counters;
import dsp.common.DeletedEstimation;
import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * STEP 3 (pairs)
 *
 * Input : Step 1 output ("w1 w2 w3 \t r0 \t r1") AND Step 2 output ("r \t N0 \t T01 \t N1 \t T10")
 * Output: "w1 w2 w3 \t P"
 *
 * Reduce-side join on r, where a trigram's r is r0 + r1 (Meni's decision), then
 *   P = (T01_r + T10_r) / (N * (N0_r + N1_r))
 * N is the total number of trigram instances (Step 1's N_TOTAL), passed in as the 4th argument.
 * A trigram whose r has no table row, or with N0_r + N1_r == 0, is a 0/0 case: it is skipped
 * and counted in SKIPPED_ZERO_DENOMINATOR (Meni: ignore those cases).
 *
 * Memory (pairs: no assumptions): the key is (r, tag) with tag 0 = Step 2 row and 1 = trigram.
 * Records are sorted by r and then tag, and grouped by r only, so each reduce call sees the
 * table row FIRST and then streams the trigrams. Nothing but the one row is kept in memory.
 */
public class Step3Probability {
    private static final int TABLE = 0;
    private static final int TRIGRAM = 1;

    /** Sorts by r, then table row before trigrams. */
    public static class JoinKey implements WritableComparable<JoinKey> {
        long r;
        int tag;

        public JoinKey() {}

        JoinKey(long r, int tag) {
            this.r = r;
            this.tag = tag;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(r);
            out.writeInt(tag);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            r = in.readLong();
            tag = in.readInt();
        }

        @Override
        public int compareTo(JoinKey other) {
            int order = Long.compare(r, other.r);
            return order != 0 ? order : Integer.compare(tag, other.tag);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof JoinKey && compareTo((JoinKey) other) == 0;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(r) * 31 + tag;
        }
    }

    /** Every record of one r goes to the same reducer, whatever its tag. */
    public static class RPartitioner extends Partitioner<JoinKey, Text> {
        @Override
        public int getPartition(JoinKey key, Text value, int numPartitions) {
            return (Long.hashCode(key.r) & Integer.MAX_VALUE) % numPartitions;
        }
    }

    /** One reduce call per r: the tag is ignored when grouping. */
    public static class RGrouping extends WritableComparator {
        public RGrouping() {
            super(JoinKey.class, true);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            return Long.compare(((JoinKey) a).r, ((JoinKey) b).r);
        }
    }

    public static class Map extends Mapper<LongWritable, Text, JoinKey, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            String[] fields = line.split("\t", -1);
            try {
                if (fields.length == 5) {
                    // Step 2 row: "r \t N0 \t T01 \t N1 \t T10"
                    long r = Long.parseLong(fields[0].trim());
                    String row = line.substring(line.indexOf('\t') + 1);
                    DeletedEstimation.parseRow(row); // validate
                    context.write(new JoinKey(r, TABLE), new Text(row));
                } else if (fields.length == 3 && !fields[0].trim().isEmpty()) {
                    // Step 1 line: "w1 w2 w3 \t r0 \t r1"; the trigram's r is r0 + r1
                    long r0 = Long.parseLong(fields[1].trim());
                    long r1 = Long.parseLong(fields[2].trim());
                    if (r0 < 0 || r1 < 0) throw new NumberFormatException("negative count");
                    context.write(new JoinKey(Math.addExact(r0, r1), TRIGRAM), new Text(fields[0]));
                } else {
                    context.getCounter(Counters.MALFORMED_STEP_INPUT_LINES).increment(1);
                }
            } catch (NumberFormatException | IOException e) {
                context.getCounter(Counters.MALFORMED_STEP_INPUT_LINES).increment(1);
            }
        }
    }

    public static class Reduce extends Reducer<JoinKey, Text, Text, Text> {
        private long totalN;

        @Override
        protected void setup(Context context) {
            totalN = Long.parseLong(context.getConfiguration().get("N"));
        }

        @Override
        protected void reduce(JoinKey key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long[] row = null;
            for (Text value : values) {
                // Hadoop updates 'key' as the iterator advances, so key.tag is this value's tag.
                if (key.tag == TABLE) {
                    row = DeletedEstimation.parseRow(value.toString());
                    continue;
                }
                if (row == null || !DeletedEstimation.defined(row[DeletedEstimation.N0], row[DeletedEstimation.N1])) {
                    context.getCounter(Counters.SKIPPED_ZERO_DENOMINATOR).increment(1);
                    continue;
                }
                double p = DeletedEstimation.probability(totalN, row[DeletedEstimation.N0],
                        row[DeletedEstimation.T01], row[DeletedEstimation.N1], row[DeletedEstimation.T10]);
                context.write(value, new Text(Double.toString(p)));
            }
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
        Job job = Jobs.create(conf, "pairs-step3-probability", Step3Probability.class, paths[0], paths[2]);
        FileInputFormat.addInputPath(job, new Path(paths[1]));
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setPartitionerClass(RPartitioner.class);
        job.setGroupingComparatorClass(RGrouping.class);
        job.setMapOutputKeyClass(JoinKey.class);
        job.setMapOutputValueClass(Text.class);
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
