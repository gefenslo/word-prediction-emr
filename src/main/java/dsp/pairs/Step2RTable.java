package dsp.pairs;

import dsp.common.CountMetadata;
import dsp.common.Counters;
import dsp.common.DeletedEstimation;
import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.IOException;

/**
 * STEP 2 (pairs)
 *
 * Input : "w1 w2 w3 \t r0 \t r1"   (Step 1 output)
 * Output: "r \t N0_r \t T01_r \t N1_r \t T10_r"
 *
 * Each trigram contributes in two directions:
 *   key r0 -> N0 += 1, T01 += r1
 *   key r1 -> N1 += 1, T10 += r0
 * Note r0 or r1 can be 0 (trigram seen in only one part) — those rows are kept.
 *
 * Pairs style: one small record per (r, contribution); the mapper keeps nothing in memory
 * between lines. The reducer doubles as the combiner (adding 4 numbers is associative, and
 * its input and output types are the same). Switch the combiner off with -Duse.combiner=false.
 */
public class Step2RTable {

    public static class Map extends Mapper<LongWritable, Text, LongWritable, Text> {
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
            // Part-0 side: one type with r0 occurrences; r1 of its instances are in part 1.
            context.write(new LongWritable(r0),
                    new Text(DeletedEstimation.formatRow(new long[] {1, r1, 0, 0})));
            // Part-1 side: the mirror image.
            context.write(new LongWritable(r1),
                    new Text(DeletedEstimation.formatRow(new long[] {0, 0, 1, r0})));
        }
    }

    /** Adds the 4-number records of one r; used both as combiner and as reducer. */
    public static class Reduce extends Reducer<LongWritable, Text, LongWritable, Text> {
        @Override
        protected void reduce(LongWritable r, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long[] total = new long[4];
            for (Text value : values) {
                DeletedEstimation.addInto(total, DeletedEstimation.parseRow(value.toString()));
            }
            context.write(r, new Text(DeletedEstimation.formatRow(total)));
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
        Job job = Jobs.create(conf, "pairs-step2-rtable", Step2RTable.class, paths[0], paths[1]);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        if (conf.getBoolean("use.combiner", true)) {
            job.setCombinerClass(Reduce.class);
        }
        job.setMapOutputKeyClass(LongWritable.class);
        job.setMapOutputValueClass(Text.class);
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
