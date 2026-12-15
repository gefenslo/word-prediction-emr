package dsp.pairs;

import dsp.common.Counters;
import dsp.common.CountMetadata;
import dsp.common.Jobs;
import dsp.common.MalformedLines;
import dsp.common.NgramLine;
import dsp.common.StopWords;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * STEP 1 (pairs) 
 * Input : corpus lines  "w1 w2 w3 \t year \t count \t pages \t books"
 * Output: "w1 w2 w3 \t r0 \t r1"   (count in part 0, count in part 1)
 *
 * - Drop trigrams containing a stop word.
 * - Assign each LINE, including its year, to part 0 or 1 using a reproducible hash.
 *   A trigram may have counts in both parts; it may also occur in only one part.
 * - Keep the same split.seed and splitting rule in the stripes implementation.
 * - Count N (total instances) with Counters.N_TOTAL.
 */
public class Step1Count {

    public static class Map extends Mapper<LongWritable, Text, Text, Text> {
        private StopWords stopWords;
        private MessageDigest splitHash;
        private byte[] splitSeed;
        private final MalformedLines malformed = new MalformedLines();

        @Override
        protected void setup(Context context) throws IOException {
            stopWords = StopWords.load();
            splitSeed = context.getConfiguration().get("split.seed", "0")
                    .getBytes(StandardCharsets.UTF_8);
            try {
                splitHash = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IOException("SHA-256 is unavailable", e);
            }
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String rawLine = value.toString();
            NgramLine line = NgramLine.parse(rawLine);
            if (line == null) {
                malformed.record(context, rawLine);
                return;
            }
            if (line.count <= 0) {
                context.getCounter(Counters.NON_POSITIVE_INPUT_LINES).increment(1);
                return;
            }
            if (stopWords.containsAny(line.words)) {
                context.getCounter(Counters.STOP_WORD_INPUT_LINES).increment(1);
                return;
            }

            splitHash.update(splitSeed);
            splitHash.update((byte) 0);
            int part = splitHash.digest(rawLine.getBytes(StandardCharsets.UTF_8))[0] & 1;

            Text counts = new Text(part == 0 ? line.count + "\t0" : "0\t" + line.count);
            context.write(new Text(line.trigram()), counts);
        }
    }

    public static class Reduce extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text trigram, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long[] totals = sumCounts(values);
            context.getCounter(Counters.N_TOTAL).increment(Math.addExact(totals[0], totals[1]));
            context.write(trigram, new Text(totals[0] + "\t" + totals[1]));
        }
    }

    /** Sums local counts without incrementing N_TOTAL, which is counted only in Reduce. */
    public static class Combine extends Reducer<Text, Text, Text, Text> {
        @Override
        protected void reduce(Text trigram, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long[] totals = sumCounts(values);
            context.write(trigram, new Text(totals[0] + "\t" + totals[1]));
        }
    }

    /** Streams the values, storing only two counters regardless of group size. */
    private static long[] sumCounts(Iterable<Text> values) {
        long r0 = 0;
        long r1 = 0;
        for (Text value : values) {
            String[] counts = value.toString().split("\t");
            r0 = Math.addExact(r0, Long.parseLong(counts[0]));
            r1 = Math.addExact(r1, Long.parseLong(counts[1]));
        }
        return new long[] {r0, r1};
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (paths.length != 2) {
            System.err.println("Usage: Step1Count [-Dname=value ...] <input> <output>");
            System.exit(2);
            return;
        }
        Job job = Jobs.create(conf, "pairs-step1-count", Step1Count.class, paths[0], paths[1]);
        Jobs.setCorpusInput(job);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        if (conf.getBoolean("use.combiner", true)) {
            job.setCombinerClass(Combine.class);
        }
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("N_TOTAL=" + CountMetadata.write(job, paths[1]));
        }
        System.exit(success ? 0 : 1);
    }
}
