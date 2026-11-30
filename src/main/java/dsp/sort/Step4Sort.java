package dsp.sort;

import dsp.common.Jobs;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * STEP 4 (shared by pairs and stripes) — owner: Partner A
 *
 * Input : "w1 w2 w3 \t P"
 * Output: same lines, ordered by (1) w1 w2 ascending, (2) P descending.
 *
 * Secondary sort: composite key (w1 w2, P), a comparator that sorts P descending,
 * and a partitioner on w1 w2 only (so one w1 w2 never spans two reducers).
 * For one globally sorted file: TotalOrderPartitioner, or a single reducer if it is small enough.
 */
public class Step4Sort {

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            // TODO: emit composite key
        }
    }

    public static class Reduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // TODO: write lines out in order
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Jobs.create(conf, "step4-sort", Step4Sort.class, args[0], args[1]);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
