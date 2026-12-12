package dsp.stripes;

import dsp.common.Counters;
import dsp.common.CountMetadata;
import dsp.common.Jobs;
import dsp.common.MalformedLines;
import dsp.common.NgramLine;
import dsp.common.StopWords;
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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * STEP 1 (stripes) 
 *
 * Input : corpus lines  "w1 w2 w3 \t year \t count \t pages \t books"
 * Output: "w1 w2 w3 \t r0 \t r1"   (count in part 0, count in part 1)
 *
 * - Drop trigrams containing a stop word.
 * - Assign each LINE to part 0 or 1 with the same hash rule and split.seed as pairs.
 *   A trigram can occur in both parts or only in one part.
 * - Count N (total instances) with Counters.N_TOTAL.
 *
 * STRIPES: the mapper emits key "w1 w2" with a stripe {w3 -> counts per part} (MapWritable),
 * and the reducer merges the stripes in H_sum (assumed to fit in memory — justify in README).
 */
public class Step1Count {

    public static class Map extends Mapper<LongWritable, Text, Text, MapWritable> {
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

            MapWritable stripe = new MapWritable();
            stripe.put(new Text(line.words[2]),
                    new Text(part == 0 ? line.count + "\t0" : "0\t" + line.count));
            context.write(new Text(line.words[0] + " " + line.words[1]), stripe);
        }
    }

    public static class Reduce extends Reducer<Text, MapWritable, Text, Text> {
        @Override
        protected void reduce(Text prefix, Iterable<MapWritable> values, Context context)
                throws IOException, InterruptedException {
            MapWritable totals = mergeStripes(values);
            for (java.util.Map.Entry<Writable, Writable> entry : totals.entrySet()) {
                String[] counts = entry.getValue().toString().split("\t");
                long r0 = Long.parseLong(counts[0]);
                long r1 = Long.parseLong(counts[1]);
                context.getCounter(Counters.N_TOTAL).increment(Math.addExact(r0, r1));
                context.write(new Text(prefix.toString() + " " + entry.getKey().toString()),
                        new Text(r0 + "\t" + r1));
            }
        }
    }

    /** Preserves the map output types and counts N_TOTAL only in the final reducer. */
    public static class Combine extends Reducer<Text, MapWritable, Text, MapWritable> {
        @Override
        protected void reduce(Text prefix, Iterable<MapWritable> values, Context context)
                throws IOException, InterruptedException {
            context.write(prefix, mergeStripes(values));
        }
    }

    /** Stores H_sum for one prefix, never a table of all corpus trigrams. */
    private static MapWritable mergeStripes(Iterable<MapWritable> stripes) {
        MapWritable totals = new MapWritable();
        for (MapWritable stripe : stripes) {
            for (java.util.Map.Entry<Writable, Writable> entry : stripe.entrySet()) {
                String[] incoming = entry.getValue().toString().split("\t");
                long r0 = Long.parseLong(incoming[0]);
                long r1 = Long.parseLong(incoming[1]);
                Writable previous = totals.get(entry.getKey());
                if (previous != null) {
                    String[] counts = previous.toString().split("\t");
                    r0 = Math.addExact(r0, Long.parseLong(counts[0]));
                    r1 = Math.addExact(r1, Long.parseLong(counts[1]));
                }
                // Hadoop reuses input objects, so keep independent keys and values in H_sum.
                totals.put(new Text(entry.getKey().toString()), new Text(r0 + "\t" + r1));
            }
        }
        return totals;
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (paths.length != 2) {
            System.err.println("Usage: Step1Count [-Dname=value ...] <input> <output>");
            System.exit(2);
            return;
        }
        Job job = Jobs.create(conf, "stripes-step1-count", Step1Count.class, paths[0], paths[1]);
        Jobs.setCorpusInput(job);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        if (conf.getBoolean("use.combiner", true)) {
            job.setCombinerClass(Combine.class);
        }
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(MapWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        boolean success = job.waitForCompletion(true);
        if (success) {
            System.out.println("N_TOTAL=" + CountMetadata.write(job, paths[1]));
        }
        System.exit(success ? 0 : 1);
    }
}
