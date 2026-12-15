package dsp.sort;

import dsp.common.CountMetadata;
import dsp.common.Jobs;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.compress.CompressionCodecFactory;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.hadoop.util.GenericOptionsParser;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * Step 4, shared by pairs and stripes. Input/output: "w1 w2 w3\tP".
 * Sorts by prefix ascending, probability descending, then w3 ascending for ties.
 * Reducers stream their values; no group is collected in memory.
 * Prefix range partitioning keeps a prefix on one reducer. Read part-r-* files
 * in filename order to obtain global order. A bounded input sample supplies
 * the range boundaries. Sampling affects balance, never sorting correctness.
 */
public class Step4Sort {
    private static final String BOUNDARIES = "sort.range.boundaries";

    public static class SortKey implements WritableComparable<SortKey> {
        private final Text prefix = new Text();
        private final Text nextWord = new Text();
        private double probability;

        public SortKey() {}

        public SortKey(String prefix, String nextWord, double probability) {
            this.prefix.set(prefix);
            this.nextWord.set(nextWord);
            this.probability = probability;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            prefix.write(out);
            out.writeDouble(probability);
            nextWord.write(out);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            prefix.readFields(in);
            probability = in.readDouble();
            nextWord.readFields(in);
        }

        @Override
        public int compareTo(SortKey other) {
            int order = prefix.compareTo(other.prefix);
            if (order != 0) return order;
            order = Double.compare(other.probability, probability);
            return order != 0 ? order : nextWord.compareTo(other.nextWord);
        }
    }

    private static class ProbabilityLine {
        private final SortKey key;
        private final String probabilityText;

        private ProbabilityLine(SortKey key, String probabilityText) {
            this.key = key;
            this.probabilityText = probabilityText;
        }
    }

    private static ProbabilityLine parse(String line) throws IOException {
        String[] fields = line.split("\t", -1);
        if (fields.length != 2) {
            throw new IOException("Expected trigram<TAB>probability: " + line);
        }
        String[] words = fields[0].trim().split("\\s+");
        if (words.length != 3) {
            throw new IOException("Expected exactly three words: " + line);
        }
        String probabilityText = fields[1].trim();
        double probability;
        try {
            probability = Double.parseDouble(probabilityText);
        } catch (NumberFormatException e) {
            throw new IOException("Invalid probability: " + line, e);
        }
        if (Double.isNaN(probability) || Double.isInfinite(probability)
                || probability < 0 || probability > 1) {
            throw new IOException("Probability must be finite and between 0 and 1: " + line);
        }
        if (probability == 0) probability = 0; // Treat -0.0 and 0.0 equally.
        return new ProbabilityLine(new SortKey(words[0] + " " + words[1],
                words[2], probability), probabilityText);
    }

    public static class Map extends Mapper<LongWritable, Text, SortKey, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            ProbabilityLine line = parse(value.toString());
            context.write(line.key, new Text(line.probabilityText));
        }
    }

    public static class Reduce extends Reducer<SortKey, Text, Text, Text> {
        @Override
        protected void reduce(SortKey key, Iterable<Text> probabilities, Context context)
                throws IOException, InterruptedException {
            Text trigram = new Text(key.prefix.toString() + " " + key.nextWord.toString());
            for (Text probability : probabilities) {
                context.write(trigram, probability);
            }
        }
    }

    /** Binary-searches prefix boundaries; probabilities never affect the partition. */
    public static class PrefixRangePartitioner extends Partitioner<SortKey, Text>
            implements Configurable {
        private Configuration conf;
        private Text[] boundaries = new Text[0];

        @Override
        public void setConf(Configuration conf) {
            this.conf = conf;
            String[] encoded = conf.getStrings(BOUNDARIES);
            boundaries = new Text[encoded == null ? 0 : encoded.length];
            for (int i = 0; i < boundaries.length; i++) {
                boundaries[i] = new Text(new String(Base64.getDecoder().decode(encoded[i]),
                        StandardCharsets.UTF_8));
            }
        }

        @Override
        public Configuration getConf() {
            return conf;
        }

        @Override
        public int getPartition(SortKey key, Text value, int numPartitions) {
            if (numPartitions != boundaries.length + 1) {
                throw new IllegalStateException("Reducer count does not match prefix ranges");
            }
            int low = 0;
            int high = boundaries.length;
            while (low < high) {
                int mid = (low + high) >>> 1;
                if (key.prefix.compareTo(boundaries[mid]) >= 0) low = mid + 1;
                else high = mid;
            }
            return low;
        }
    }

    /**
     * Samples short windows spread over the input's BYTE volume. Giving every
     * file/split the same sample budget badly overweights tiny part files.
     * The default 64 windows read at most 512 records each; a reservoir retains
     * at most 10,000 prefixes. This is a bounded sample, not a table of all keys.
     * Byte spacing approximates record volume; boundaries affect load balance
     * only, never global sorting correctness. Very small inputs are read once.
     */
    private static int configureRanges(Job job, int requestedReducers) throws Exception {
        Configuration conf = job.getConfiguration();
        conf.unset(BOUNDARIES);
        if (requestedReducers == 1) return 1;

        int capacity = conf.getInt("sort.sample.size", 10000);
        int maxWindows = conf.getInt("sort.sample.splits", 64);
        int maxLines = conf.getInt("sort.sample.lines.per.split", 512);
        if (capacity <= 0 || maxWindows <= 0 || maxLines <= 0) {
            throw new IllegalArgumentException("Sort sampling limits must be positive");
        }
        List<Text> sample = new ArrayList<>();
        Random random = new Random(conf.getLong("sort.sample.seed", 0));
        long seen = 0;
        TextInputFormat input = new TextInputFormat();
        List<InputSplit> splits = input.getSplits(job);
        long totalBytes = 0;
        for (InputSplit split : splits) {
            if (!(split instanceof FileSplit)) throw new IOException("Expected text file splits");
            totalBytes = Math.addExact(totalBytes, split.getLength());
        }
        if (totalBytes == 0) return 1;
        boolean smallInput = totalBytes <= 65536;
        int windows = smallInput ? splits.size() : maxWindows;
        int splitIndex = 0;
        long splitOffset = 0;
        CompressionCodecFactory codecs = new CompressionCodecFactory(conf);
        for (int i = 0; i < windows; i++) {
            FileSplit window;
            if (smallInput) {
                window = (FileSplit) splits.get(i);
            } else {
                // One deterministic random byte position per equal-volume stratum.
                long position = Math.min(totalBytes - 1,
                        (long) ((i + random.nextDouble()) * ((double) totalBytes / windows)));
                while (splitIndex < splits.size() - 1
                        && position >= splitOffset + splits.get(splitIndex).getLength()) {
                    splitOffset += splits.get(splitIndex++).getLength();
                }
                FileSplit source = (FileSplit) splits.get(splitIndex);
                long within = position - splitOffset;
                // Arbitrary compressed byte offsets are not necessarily record boundaries.
                // For compressed files use the valid split selected by TextInputFormat.
                window = codecs.getCodec(source.getPath()) == null
                        ? new FileSplit(source.getPath(), source.getStart() + within,
                                source.getLength() - within, new String[0])
                        : source;
            }
            TaskAttemptContext context = new TaskAttemptContextImpl(conf, new TaskAttemptID());
            try (RecordReader<LongWritable, Text> reader = input.createRecordReader(window, context)) {
                reader.initialize(window, context);
                int lines = 0;
                while ((smallInput || lines < maxLines) && reader.nextKeyValue()) {
                    lines++;
                    Text prefix = parse(reader.getCurrentValue().toString()).key.prefix;
                    seen++;
                    if (sample.size() < capacity) sample.add(new Text(prefix));
                    else {
                        long replacement = (long) (random.nextDouble() * seen);
                        if (replacement < capacity) sample.set((int) replacement, new Text(prefix));
                    }
                }
            }
        }
        if (sample.isEmpty()) return 1;
        Collections.sort(sample);
        List<String> encoded = new ArrayList<>();
        Text previous = sample.get(0);
        for (int i = 1; i < requestedReducers; i++) {
            Text boundary = sample.get((int) ((long) i * sample.size() / requestedReducers));
            if (boundary.compareTo(previous) > 0) {
                encoded.add(Base64.getEncoder().encodeToString(
                        boundary.toString().getBytes(StandardCharsets.UTF_8)));
                previous = boundary;
            }
        }
        if (!encoded.isEmpty()) conf.setStrings(BOUNDARIES, encoded.toArray(new String[0]));
        return encoded.size() + 1;
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (paths.length != 2) {
            System.err.println("Usage: Step4Sort [-Dsort.reducers=4 ...] <input> <output>");
            System.exit(2);
            return;
        }
        int requestedReducers = conf.getInt("sort.reducers", 4);
        if (requestedReducers < 1) {
            throw new IllegalArgumentException("sort.reducers must be at least 1");
        }
        Job job = Jobs.create(conf, "step4-sort", Step4Sort.class, paths[0], paths[1]);
        job.setInputFormatClass(TextInputFormat.class);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setPartitionerClass(PrefixRangePartitioner.class);
        job.setMapOutputKeyClass(SortKey.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(configureRanges(job, requestedReducers));
        System.out.println("SORT_REDUCERS=" + job.getNumReduceTasks());
        boolean success = job.waitForCompletion(true);
        if (success) {
            CountMetadata.writeCounters(job, paths[1]); // for the statistics report
            System.out.println("SORT_OUTPUT_RECORDS="
                    + job.getCounters().findCounter(TaskCounter.REDUCE_OUTPUT_RECORDS).getValue());
        }
        System.exit(success ? 0 : 1);
    }
}
