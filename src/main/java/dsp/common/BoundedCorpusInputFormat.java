package dsp.common;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Reads a bounded prefix of evenly spaced splits for format checks and size tests, not random sampling. */
public class BoundedCorpusInputFormat extends InputFormat<LongWritable, Text> {
    public static final String SPLIT_LIMIT = "sample.split.limit";
    public static final String RECORD_LIMIT = "sample.record.limit";

    /** Both limits are required together so a format check cannot scan the whole corpus. */
    public static boolean enabled(Configuration conf) {
        int splits = conf.getInt(SPLIT_LIMIT, 0);
        long records = conf.getLong(RECORD_LIMIT, 0);
        if (splits < 0 || records < 0 || (splits == 0) != (records == 0)) {
            throw new IllegalArgumentException("Set both sample.split.limit and sample.record.limit "
                    + "to positive values, or leave both at zero");
        }
        return splits > 0;
    }

    private InputFormat<LongWritable, Text> delegate(Configuration conf) {
        if ("text".equals(conf.get(Jobs.INPUT_FORMAT_KEY))) return new TextInputFormat();
        return new SequenceFileInputFormat<LongWritable, Text>();
    }

    @Override
    public List<InputSplit> getSplits(JobContext context) throws IOException, InterruptedException {
        if (!enabled(context.getConfiguration())) {
            throw new IllegalArgumentException("Bounded input requires both sample limits");
        }
        List<InputSplit> splits = delegate(context.getConfiguration()).getSplits(context);
        int limit = context.getConfiguration().getInt(SPLIT_LIMIT, 0);
        int selected = Math.min(limit, splits.size());
        // Evenly spaced splits from the first to the last: the corpus is sorted, so a prefix would
        // only contain trigrams that start with symbols and digits. One split means the first one.
        List<InputSplit> chosen = new ArrayList<InputSplit>(selected);
        for (int i = 0; i < selected; i++) {
            int index = selected == 1 ? 0 : (int) ((long) i * (splits.size() - 1) / (selected - 1));
            chosen.add(splits.get(index));
        }
        return chosen;
    }

    @Override
    public RecordReader<LongWritable, Text> createRecordReader(InputSplit split, TaskAttemptContext context)
            throws IOException, InterruptedException {
        if (!enabled(context.getConfiguration())) {
            throw new IllegalArgumentException("Bounded input requires both sample limits");
        }
        final RecordReader<LongWritable, Text> reader = delegate(context.getConfiguration())
                .createRecordReader(split, context);
        final long limit = context.getConfiguration().getLong(RECORD_LIMIT, 0);
        return new RecordReader<LongWritable, Text>() {
            private long count;
            private boolean finished;

            @Override
            public void initialize(InputSplit input, TaskAttemptContext task)
                    throws IOException, InterruptedException {
                reader.initialize(input, task);
            }

            @Override
            public boolean nextKeyValue() throws IOException, InterruptedException {
                // Stop the reader itself; returning early in a mapper would still scan its entire split.
                if (finished || count >= limit) {
                    finished = true;
                    return false;
                }
                if (!reader.nextKeyValue()) {
                    finished = true;
                    return false;
                }
                count++;
                return true;
            }

            @Override
            public LongWritable getCurrentKey() throws IOException, InterruptedException {
                return reader.getCurrentKey();
            }

            @Override
            public Text getCurrentValue() throws IOException, InterruptedException {
                return reader.getCurrentValue();
            }

            @Override
            public float getProgress() throws IOException, InterruptedException {
                if (finished || count >= limit) return 1.0f;
                return Math.max(reader.getProgress(), (float) ((double) count / limit));
            }

            @Override
            public void close() throws IOException {
                reader.close();
            }
        };
    }
}
