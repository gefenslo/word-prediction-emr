package dsp.stripes;

import dsp.common.Counters;
import dsp.common.Jobs;
import dsp.common.NgramLine;
import dsp.common.StopWords;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * STEP 1 (stripes) — owner: Partner A
 *
 * Input : corpus lines  "w1 w2 w3 \t year \t count \t pages \t books"
 * Output: "w1 w2 w3 \t r0 \t r1"   (count in part 0, count in part 1)
 *
 * - Drop trigrams containing a stop word.
 * - Assign each LINE (not each trigram) to part 0 or 1, so one trigram gets counts in both parts.
 * - Count N (total instances) with Counters.N_TOTAL.
 *
 * STRIPES: the mapper emits key "w1 w2" with a stripe {w3 -> counts per part} (MapWritable),
 * and the reducer merges the stripes in H_sum (assumed to fit in memory — justify in README).
 */
public class Step1Count {

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        private StopWords stopWords;

        @Override
        protected void setup(Context context) throws IOException {
            stopWords = StopWords.load(context.getConfiguration());
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            NgramLine line = NgramLine.parse(value.toString());
            if (line == null || stopWords.containsAny(line.words)) return;
            // TODO: choose part 0/1 for this line (e.g. random, or a hash of the line's offset)
            // TODO: emit (trigram, "part \t count")
        }
    }

    public static class Reduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text trigram, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            // TODO: sum counts per part -> r0, r1
            // TODO: context.getCounter(Counters.N_TOTAL).increment(r0 + r1);
            // TODO: emit (trigram, "r0 \t r1")
        }
    }

    // TODO: Combiner (local aggregation) — needed for the statistics report with/without it

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Jobs.create(conf, "stripes-step1-count", Step1Count.class, args[0], args[1]);
        Jobs.setCorpusInput(job);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
