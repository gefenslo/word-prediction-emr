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
 * STEP 2 (stripes) — owner: Partner B
 *
 * Input : "w1 w2 w3 \t r0 \t r1"   (Step 1 output)
 * Output: "r \t N0_r \t T01_r \t N1_r \t T10_r"
 *
 * Each trigram contributes in two directions:
 *   key r0 -> N0 += 1, T01 += r1
 *   key r1 -> N1 += 1, T10 += r0
 * STRIPES: emit one stripe per r from in-mapper aggregation instead of a record per trigram.
 * Note r0 or r1 can be 0 (trigram seen in only one part) — keep those records.
 */
public class Step2RTable {

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // TODO: parse r0, r1; emit two records (r0 -> part-0 contribution, r1 -> part-1 contribution)
        }
    }

    public static class Reduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text r, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // TODO: sum N0, T01, N1, T10 for this r and emit them
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Jobs.create(conf, "stripes-step2-rtable", Step2RTable.class, args[0], args[1]);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
