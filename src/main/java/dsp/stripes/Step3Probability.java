package dsp.stripes;

import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * STEP 3 (stripes) — owner: Partner B
 *
 * Input : Step 1 output ("w1 w2 w3 \t r0 \t r1") AND Step 2 output ("r \t N0 \t T01 \t N1 \t T10")
 * Output: "w1 w2 w3 \t P"
 *
 * Reduce-side join on r, then
 *   P = (T01_r + T10_r) / (N * (N0_r + N1_r))
 * N comes from Step 1's N_TOTAL counter, passed in via the Configuration ("N").
 *
 * OPEN QUESTION (see README): which r — r0 + r1 (whole corpus)? Confirm with Meni.
 * STRIPES: may hold H_sum in memory; still may NOT hold "r -> all its trigrams".
 * Memory (pairs): may not assume a whole r-group fits in memory — make the N/T record
 * arrive FIRST in each reduce call (secondary sort), then stream the trigrams.
 */
public class Step3Probability {

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // TODO: tell the two inputs apart, emit both keyed by r
        }
    }

    public static class Reduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text r, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // TODO: read N/T record first, then emit (trigram, P) for every trigram with this r
        }
    }

    public static void main(String[] args) throws Exception {
        // args: <step1 output> <step2 output> <out> <N>
        Configuration conf = new Configuration();
        conf.set("N", args[3]);
        Job job = Jobs.create(conf, "stripes-step3-probability", Step3Probability.class, args[0], args[2]);
        org.apache.hadoop.mapreduce.lib.input.FileInputFormat.addInputPath(job, new org.apache.hadoop.fs.Path(args[1]));
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
