package dsp.common;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.io.IOException;

/** Small helpers so every step's main() looks the same. */
public final class Jobs {
    /** Set to "text" to read plain text files (local testing); default reads the real SequenceFiles. */
    public static final String INPUT_FORMAT_KEY = "input.format";

    private Jobs() {}

    public static Job create(Configuration conf, String name, Class<?> stepClass, String in, String out) throws IOException {
        Job job = Job.getInstance(conf, name);
        job.setJarByClass(stepClass);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    /** Step 1 only: the Google dataset is SequenceFile (LongWritable, Text); local samples are plain text. */
    public static void setCorpusInput(Job job) {
        if (BoundedCorpusInputFormat.enabled(job.getConfiguration())) {
            job.setInputFormatClass(BoundedCorpusInputFormat.class);
        } else if ("text".equals(job.getConfiguration().get(INPUT_FORMAT_KEY))) {
            job.setInputFormatClass(TextInputFormat.class);
        } else {
            job.setInputFormatClass(SequenceFileInputFormat.class);
        }
    }
}
