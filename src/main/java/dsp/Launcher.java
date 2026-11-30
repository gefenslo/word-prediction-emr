package dsp;

import com.amazonaws.auth.profile.ProfileCredentialsProvider;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.*;

import java.util.ArrayList;
import java.util.List;

/**
 * Runs on YOUR computer: starts an EMR cluster that runs Steps 1-4 in order, then shuts down.
 * Owner: Partner A
 *
 * Usage: Launcher <pairs|stripes> <bucket>
 * AWS keys come from ~/.aws/credentials (never commit them).
 *
 * TODO: Step 3 needs N from Step 1's N_TOTAL counter. Options: have Step 1 write N to S3
 *       and Step 3 read it in setup(), or run the steps from one driver class on the cluster.
 */
public class Launcher {

    static final String CORPUS = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    public static void main(String[] args) {
        String style = args[0];   // "pairs" or "stripes"
        String bucket = args[1];  // e.g. "s3://my-dsp-ass2-bucket"
        String jar = bucket + "/jars/dsp-ass2-1.0.jar";
        String out = bucket + "/output/" + style;
        String pkg = "dsp." + style + ".";

        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withCredentials(new ProfileCredentialsProvider())
                .withRegion(Regions.US_EAST_1)
                .build();

        List<StepConfig> steps = new ArrayList<>();
        steps.add(step("step1-count", jar, pkg + "Step1Count", CORPUS, out + "/step1"));
        steps.add(step("step2-rtable", jar, pkg + "Step2RTable", out + "/step1", out + "/step2"));
        steps.add(step("step3-probability", jar, pkg + "Step3Probability", out + "/step1", out + "/step2", out + "/step3", "TODO_N"));
        steps.add(step("step4-sort", jar, "dsp.sort.Step4Sort", out + "/step3", out + "/final"));

        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(2)                 // start small: every run costs money
                .withMasterInstanceType("m4.large")
                .withSlaveInstanceType("m4.large")
                .withKeepJobFlowAliveWhenNoSteps(false)
                .withPlacement(new PlacementType("us-east-1a"));

        RunJobFlowRequest request = new RunJobFlowRequest()
                .withName("dsp-ass2-" + style)
                .withReleaseLabel("emr-5.36.2")       // Hadoop 2.10, Java 8
                .withInstances(instances)
                .withSteps(steps)
                .withLogUri(bucket + "/logs/")
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole");

        RunJobFlowResult result = emr.runJobFlow(request);
        System.out.println("Started job flow: " + result.getJobFlowId());
    }

    private static StepConfig step(String name, String jar, String mainClass, String... args) {
        HadoopJarStepConfig hadoopJar = new HadoopJarStepConfig()
                .withJar(jar)
                .withMainClass(mainClass)
                .withArgs(args);
        return new StepConfig()
                .withName(name)
                .withHadoopJarStep(hadoopJar)
                .withActionOnFailure("TERMINATE_JOB_FLOW");
    }
}
