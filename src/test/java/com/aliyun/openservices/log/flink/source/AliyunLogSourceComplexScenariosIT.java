package com.aliyun.openservices.log.flink.source;

import com.aliyun.openservices.log.Client;
import com.aliyun.openservices.log.common.ConsumerGroupShardCheckPoint;
import com.aliyun.openservices.log.common.FastLog;
import com.aliyun.openservices.log.common.FastLogContent;
import com.aliyun.openservices.log.common.FastLogGroup;
import com.aliyun.openservices.log.common.LogGroupData;
import com.aliyun.openservices.log.common.LogItem;
import com.aliyun.openservices.log.common.LogStore;
import com.aliyun.openservices.log.common.Shard;
import com.aliyun.openservices.log.common.auth.CredentialsProvider;
import com.aliyun.openservices.log.common.auth.DefaultCredentials;
import com.aliyun.openservices.log.common.auth.StaticCredentialsProvider;
import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.auth.LogCredentialsProviderFactory;
import com.aliyun.openservices.log.flink.model.CheckpointMode;
import com.aliyun.openservices.log.flink.model.PullLogsResult;
import com.aliyun.openservices.log.flink.source.deserialization.AliyunLogDeserializationSchema;
import com.aliyun.openservices.log.request.PutLogsRequest;
import com.aliyun.openservices.log.response.ConsumerGroupCheckPointResponse;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.jobmaster.JobResult;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Complex production-like end-to-end tests against a live SLS project:
 * 1. Cascading multi-generation SplitShard + MergeShard + Savepoint restore + Rescale
 * 2. 4-generation multi-task rolling Savepoint upgrades (p=2 -> 3 -> 1 -> 4)
 * 3. Double runtime failover combined with mid-flight dynamic SplitShard
 * 4. Offline SplitShard while job is stopped (unread parent tail draining + chained Savepoints)
 * 5. Concurrent streaming job + bounded stop.time backfill job on the same Logstore
 */
public class AliyunLogSourceComplexScenariosIT {

    private static final Map<String, List<String>> BUCKETS = new ConcurrentHashMap<>();

    // Hash key routing constants for 2-shard initial layout:
    // Shard 0: [00.., 80..), Shard 1: [80.., ff..]
    // Split 0 at 40.. -> Shard 2: [00.., 40..), Shard 3: [40.., 80..)
    // Split 2 at 20.. -> Shard 4: [00.., 20..), Shard 5: [20.., 40..)
    // Merge 4+5      -> Shard 6: [00.., 40..)
    private static final String KEY_00_1F = "10000000000000000000000000000000";
    private static final String KEY_20_3F = "30000000000000000000000000000000";
    private static final String KEY_40_7F = "60000000000000000000000000000000";
    private static final String KEY_80_FF = "a0000000000000000000000000000000";

    private static List<String> resetBucket(String name) {
        List<String> list = new CopyOnWriteArrayList<>();
        BUCKETS.put(name, list);
        return list;
    }

    private static class EnvStsCredentialsProviderFactory implements LogCredentialsProviderFactory {
        private static final long serialVersionUID = 1L;

        @Override
        public CredentialsProvider createCredentialsProvider() {
            String ak = System.getenv("SLS_AK");
            String sk = System.getenv("SLS_SK");
            String token = System.getenv("SLS_TOKEN");
            return new StaticCredentialsProvider(new DefaultCredentials(ak, sk, token));
        }
    }

    private static class SeqDeserializer implements AliyunLogDeserializationSchema<String> {
        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(PullLogsResult record, Collector<String> out) {
            int shard = record.getShard();
            for (LogGroupData data : record.getLogGroupList()) {
                FastLogGroup group = data.GetFastLogGroup();
                for (int i = 0; i < group.getLogsCount(); i++) {
                    FastLog log = group.getLogs(i);
                    for (int j = 0; j < log.getContentsCount(); j++) {
                        FastLogContent c = log.getContents(j);
                        if ("seq".equals(c.getKey())) {
                            out.collect("S" + shard + "|" + c.getValue());
                        }
                    }
                }
            }
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return TypeInformation.of(String.class);
        }
    }

    private static class BucketSink implements SinkFunction<String> {
        private static final long serialVersionUID = 1L;
        private final String bucketName;

        BucketSink(String bucketName) {
            this.bucketName = bucketName;
        }

        @Override
        public void invoke(String value, Context context) {
            BUCKETS.computeIfAbsent(bucketName, k -> new CopyOnWriteArrayList<>()).add(value);
        }
    }

    private static class FailOnceOnTriggersMap extends RichMapFunction<String, String> {
        private static final long serialVersionUID = 1L;
        private final String[] triggerPrefixes;
        private final String[] markerPaths;

        FailOnceOnTriggersMap(String[] triggerPrefixes, String[] markerPaths) {
            this.triggerPrefixes = triggerPrefixes;
            this.markerPaths = markerPaths;
        }

        @Override
        public String map(String value) throws Exception {
            for (int i = 0; i < triggerPrefixes.length; i++) {
                if (value.contains("|" + triggerPrefixes[i]) && !Files.exists(Paths.get(markerPaths[i]))) {
                    Files.write(Paths.get(markerPaths[i]), ("triggered-" + i).getBytes());
                    throw new RuntimeException("Simulated failure #" + (i + 1) + " on " + value);
                }
            }
            return value;
        }
    }

    private static Client createClient() {
        Assume.assumeTrue("Set -Daliyun.sls.restore.it=true to run live SLS tests",
                Boolean.getBoolean("aliyun.sls.restore.it"));
        String endpoint = System.getenv("SLS_ENDPOINT");
        String ak = System.getenv("SLS_AK");
        String sk = System.getenv("SLS_SK");
        String token = System.getenv("SLS_TOKEN");
        Assume.assumeTrue("Missing SLS env vars", endpoint != null && ak != null && sk != null);
        Client client = new Client(endpoint, ak, sk);
        if (token != null && !token.isEmpty()) {
            client.setSecurityToken(token);
        }
        return client;
    }

    private static String createTempLogstore(Client client, String project, String suffix, int shardCount) throws Exception {
        String logstore = "flink-cx-" + suffix + "-" + (System.currentTimeMillis() % 100000);
        client.CreateLogStore(project, new LogStore(logstore, 1, shardCount));
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                List<Shard> shards = client.ListShard(project, logstore).GetShards();
                if (shards != null && shards.size() == shardCount) {
                    return logstore;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(1000);
        }
        throw new RuntimeException("Timed out waiting for logstore " + logstore);
    }

    private static void deleteQuietly(Client client, String project, String logstore, String... cgs) {
        if (cgs != null) {
            for (String cg : cgs) {
                if (cg != null) {
                    try {
                        client.DeleteConsumerGroup(project, logstore, cg);
                    } catch (Exception ignored) {
                    }
                }
            }
        }
        if (logstore != null) {
            try {
                client.DeleteLogStore(project, logstore);
            } catch (Exception ignored) {
            }
        }
        client.shutdown();
    }

    private static void putBatch(Client client, String project, String logstore, String hashKey, String prefix, int from, int to) throws Exception {
        int now = (int) (System.currentTimeMillis() / 1000L);
        List<LogItem> items = new ArrayList<>();
        for (int i = from; i <= to; i++) {
            LogItem item = new LogItem(now);
            item.PushBack("seq", prefix + "-" + i);
            items.add(item);
        }
        client.PutLogs(new PutLogsRequest(project, logstore, "t", "s", items, hashKey));
    }

    private static void splitShardWithRetry(Client client, String project, String logstore, int shardId, String midHash, int expectedShardCount) throws Exception {
        long retryDeadline = System.currentTimeMillis() + 90_000;
        Exception lastErr = null;
        while (System.currentTimeMillis() < retryDeadline) {
            try {
                List<Shard> splitResp = client.SplitShard(project, logstore, shardId, midHash).GetShards();
                System.out.println("[splitShard] shard=" + shardId + " respShards=" + formatShards(splitResp));
                lastErr = null;
                break;
            } catch (Exception e) {
                lastErr = e;
                Thread.sleep(2000);
            }
        }
        if (lastErr != null) {
            throw lastErr;
        }
        long pollDeadline = System.currentTimeMillis() + 90_000;
        List<Shard> lastShards = new ArrayList<>();
        while (System.currentTimeMillis() < pollDeadline) {
            lastShards = client.ListShard(project, logstore).GetShards();
            if (lastShards.size() >= expectedShardCount) {
                System.out.println("[splitShard] ListShard settled: " + formatShards(lastShards));
                return;
            }
            Thread.sleep(1000);
        }
        throw new RuntimeException("Timed out waiting for shard count " + expectedShardCount
                + ", actual=" + formatShards(lastShards));
    }

    private static void mergeShardWithRetry(Client client, String project, String logstore, int shardId, int expectedShardCount) throws Exception {
        long retryDeadline = System.currentTimeMillis() + 90_000;
        Exception lastErr = null;
        while (System.currentTimeMillis() < retryDeadline) {
            try {
                List<Shard> mergeResp = client.MergeShards(project, logstore, shardId).GetShards();
                System.out.println("[mergeShard] shard=" + shardId + " respShards=" + formatShards(mergeResp));
                lastErr = null;
                break;
            } catch (Exception e) {
                lastErr = e;
                Thread.sleep(2000);
            }
        }
        if (lastErr != null) {
            throw lastErr;
        }
        long pollDeadline = System.currentTimeMillis() + 90_000;
        List<Shard> lastShards = new ArrayList<>();
        while (System.currentTimeMillis() < pollDeadline) {
            lastShards = client.ListShard(project, logstore).GetShards();
            if (lastShards.size() >= expectedShardCount) {
                System.out.println("[mergeShard] ListShard settled: " + formatShards(lastShards));
                return;
            }
            Thread.sleep(1000);
        }
        throw new RuntimeException("Timed out waiting for merged shard count " + expectedShardCount
                + ", actual=" + formatShards(lastShards));
    }

    private static String formatShards(List<Shard> shards) {
        if (shards == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < shards.size(); i++) {
            Shard s = shards.get(i);
            if (i > 0) sb.append(", ");
            sb.append(s.getShardId()).append(":").append(s.getStatus())
                    .append("(").append(s.getInclusiveBeginKey(), 0, Math.min(4, s.getInclusiveBeginKey().length()))
                    .append("..").append(s.getExclusiveEndKey(), 0, Math.min(4, s.getExclusiveEndKey().length())).append(")");
        }
        return sb.append("]").toString();
    }

    private static void waitForUniqueSeqCount(List<String> bucket, int expectedUnique, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (extractSeqs(bucket).size() < expectedUnique && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
    }

    private static void waitForPrefixCount(List<String> bucket, String prefix, int expectedCount, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            long count = extractSeqs(bucket).stream().filter(s -> s.startsWith(prefix)).count();
            if (count >= expectedCount) {
                return;
            }
            Thread.sleep(200);
        }
    }

    private static Map<Integer, String> getRawCheckpoints(Client client, String project, String logstore, String cg, int shardCount) {
        Map<Integer, String> map = new HashMap<>();
        for (int s = 0; s < shardCount; s++) {
            try {
                ConsumerGroupCheckPointResponse resp = client.GetCheckPoint(project, logstore, cg, s);
                for (ConsumerGroupShardCheckPoint cp : resp.getCheckPoints()) {
                    if (cp.getCheckPoint() != null && !cp.getCheckPoint().isEmpty()) {
                        map.put(cp.getShard(), cp.getCheckPoint());
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return map;
    }

    private static void waitForCheckpoints(Client client, String project, String logstore, String cg, int shardCount, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (getRawCheckpoints(client, project, logstore, cg, shardCount).size() >= shardCount) {
                return;
            }
            Thread.sleep(500);
        }
    }

    private static Set<String> extractSeqs(List<String> records) {
        Set<String> seqs = new HashSet<>();
        for (String r : records) {
            int idx = r.indexOf('|');
            if (idx > 0) {
                seqs.add(r.substring(idx + 1));
            }
        }
        return seqs;
    }

    private static MiniCluster newMiniCluster(int slots) throws Exception {
        MiniClusterConfiguration mcCfg = new MiniClusterConfiguration.Builder()
                .setConfiguration(new Configuration())
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(slots)
                .build();
        MiniCluster mc = new MiniCluster(mcCfg);
        mc.start();
        return mc;
    }

    private static JobGraph buildStreamingJobGraph(
            String endpoint,
            String project,
            String logstore,
            String cg,
            int startTs,
            int parallelism,
            String bucketName,
            String savepointPath,
            String[] failPrefixes,
            String[] failMarkers) {
        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_CHECKPOINT_MODE, CheckpointMode.ON_CHECKPOINTS.name());
        props.setProperty(ConfigConstants.LOG_MAX_NUMBER_PER_FETCH, "10");
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "200");
        props.setProperty(ConfigConstants.LOG_SHARDS_DISCOVERY_INTERVAL_MILLIS, "1500");

        AliyunLogSource<String> source = AliyunLogSource.<String>builder()
                .setProject(project)
                .setLogStore(logstore)
                .setEndpoint(endpoint)
                .setCredentialsProviderFactory(new EnvStsCredentialsProviderFactory())
                .setConsumerGroup(cg)
                .setStartingPosition(String.valueOf(startTs))
                .setProperties(props)
                .setDeserializer(new SeqDeserializer())
                .build();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(1500);
        if (failPrefixes != null && failPrefixes.length > 0) {
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(5, Time.seconds(1)));
        }

        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "sls-source")
                .uid("sls-source-uid");
        if (failPrefixes != null && failPrefixes.length > 0) {
            stream = stream.map(new FailOnceOnTriggersMap(failPrefixes, failMarkers)).uid("fail-map-uid");
        }
        stream.addSink(new BucketSink(bucketName)).uid("sink-uid");

        JobGraph jg = env.getStreamGraph().getJobGraph();
        if (savepointPath != null) {
            jg.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(savepointPath, false));
        }
        return jg;
    }

    /**
     * Scenario A: Cascading 2-generation SplitShard + MergeShard + Savepoint Restore + Scale-up (p=2 -> 3).
     */
    @Test
    public void testA_CascadingSplitAndMergeShardWithSavepointRestore() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-cascade-" + (System.currentTimeMillis() % 100000);
        File spDir = Files.createTempDirectory("sp-cascade").toFile();

        try {
            logstore = createTempLogstore(client, project, "cascade", 2);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, KEY_00_1F, "B1-S0", 1, 5);
            putBatch(client, project, logstore, KEY_80_FF, "B1-S1", 1, 5);
            Thread.sleep(1000);

            List<String> run1 = resetBucket("A-run1");
            List<String> run2 = resetBucket("A-run2");

            try (MiniCluster mc = newMiniCluster(4)) {
                JobGraph jg1 = buildStreamingJobGraph(endpoint, project, logstore, cg, startTs, 2, "A-run1", null, null, null);
                JobID jid1 = mc.submitJob(jg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(run1, 10, 45_000);

                // Gen 1 Split: Shard 0 -> Shard 2 [00..3f] + Shard 3 [40..7f]
                splitShardWithRetry(client, project, logstore, 0, "40000000000000000000000000000000", 4);
                Thread.sleep(2000);
                putBatch(client, project, logstore, KEY_00_1F, "B2-S2", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B2-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B2-S1", 1, 5);
                waitForUniqueSeqCount(run1, 25, 60_000);

                // Gen 2 Cascading Split: Shard 2 -> Shard 4 [00..1f] + Shard 5 [20..3f]
                splitShardWithRetry(client, project, logstore, 2, "20000000000000000000000000000000", 6);
                Thread.sleep(2000);
                putBatch(client, project, logstore, KEY_00_1F, "B3-S4", 1, 5);
                putBatch(client, project, logstore, KEY_20_3F, "B3-S5", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B3-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B3-S1", 1, 5);
                waitForUniqueSeqCount(run1, 45, 60_000);

                // MergeShard: Shard 4 [00..1f] + Shard 5 [20..3f] -> Shard 6 [00..3f]
                mergeShardWithRetry(client, project, logstore, 4, 7);
                Thread.sleep(2000);
                putBatch(client, project, logstore, KEY_00_1F, "B4-S6", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B4-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B4-S1", 1, 5);
                waitForUniqueSeqCount(run1, 60, 60_000);
                assertEquals("Run1 must consume exact 60 records across split+split+merge", 60, run1.size());

                // Allow readonly parent shards (0, 2, 4, 5) to drain & finish before savepoint
                Thread.sleep(3000);
                String spPath = mc.stopWithSavepoint(jid1, spDir.getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                // Write B5 to active shards (1, 3, 6) and restore with rescale p=2 -> 3
                putBatch(client, project, logstore, KEY_00_1F, "B5-S6", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B5-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B5-S1", 1, 5);
                Thread.sleep(1000);

                JobGraph jg2 = buildStreamingJobGraph(endpoint, project, logstore, cg, startTs, 3, "A-run2", spPath, null, null);
                JobID jid2 = mc.submitJob(jg2).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(run2, 15, 60_000);
                Thread.sleep(4000);
                mc.cancelJob(jid2).get(30, TimeUnit.SECONDS);

                long oldReconsumed = run2.stream()
                        .filter(s -> s.contains("|B1-") || s.contains("|B2-") || s.contains("|B3-") || s.contains("|B4-"))
                        .count();
                long newConsumed = run2.stream().filter(s -> s.contains("|B5-")).count();
                System.out.printf("[A-cascade-split-merge] Run1=%d | Run2=%d (B5=%d, oldReconsumed=%d)%n",
                        run1.size(), run2.size(), newConsumed, oldReconsumed);

                assertEquals("Must NOT re-consume any historical records from old readonly or active shards", 0, oldReconsumed);
                assertEquals("Must consume exact 15 B5 records across shards 1, 3, 6", 15, newConsumed);
            }
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    /**
     * Scenario B: 4-generation multi-task rolling Savepoint upgrades with rescaling (p=2 -> 3 -> 1 -> 4).
     */
    @Test
    public void testB_FourGenerationRollingSavepointRestartsWithRescaling() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-rolling-" + (System.currentTimeMillis() % 100000);
        File spRoot = Files.createTempDirectory("sp-rolling").toFile();

        try {
            logstore = createTempLogstore(client, project, "rolling", 2);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;
            int[] parallelisms = {2, 3, 1, 4};

            Set<String> allConsumedSeqs = new HashSet<>();
            int totalRawEmits = 0;
            String spPath = null;
            Map<Integer, String> prevCheckpoints = new HashMap<>();

            try (MiniCluster mc = newMiniCluster(4)) {
                for (int gen = 1; gen <= 4; gen++) {
                    String batchPrefix = "G" + gen;
                    putBatch(client, project, logstore, KEY_00_1F, batchPrefix + "-S0", 1, 10);
                    putBatch(client, project, logstore, KEY_80_FF, batchPrefix + "-S1", 1, 10);
                    Thread.sleep(1000);

                    String bucketName = "B-gen" + gen;
                    List<String> bucket = resetBucket(bucketName);
                    JobGraph jg = buildStreamingJobGraph(
                            endpoint, project, logstore, cg, startTs,
                            parallelisms[gen - 1], bucketName, spPath, null, null);
                    JobID jid = mc.submitJob(jg).get(30, TimeUnit.SECONDS).getJobID();

                    waitForUniqueSeqCount(bucket, 20, 60_000);
                    waitForCheckpoints(client, project, logstore, cg, 2, 15_000);
                    Thread.sleep(2500);

                    long expectedBatchCount = bucket.stream().filter(s -> s.contains("|" + batchPrefix + "-")).count();
                    long unexpectedCount = bucket.size() - expectedBatchCount;
                    Map<Integer, String> curCheckpoints = getRawCheckpoints(client, project, logstore, cg, 2);

                    System.out.printf("[B-rolling gen=%d p=%d] emitted=%d (expected=%d, unexpected=%d) cps=%d%n",
                            gen, parallelisms[gen - 1], bucket.size(), expectedBatchCount, unexpectedCount, curCheckpoints.size());

                    assertEquals("Gen " + gen + " must NOT re-consume previous batches", 0, unexpectedCount);
                    assertEquals("Gen " + gen + " must consume exact 20 new records", 20, expectedBatchCount);
                    assertEquals("ConsumerGroup checkpoints should exist for both shards", 2, curCheckpoints.size());
                    if (!prevCheckpoints.isEmpty()) {
                        assertFalse("Shard 0 checkpoint should advance in gen " + gen,
                                prevCheckpoints.get(0).equals(curCheckpoints.get(0)));
                        assertFalse("Shard 1 checkpoint should advance in gen " + gen,
                                prevCheckpoints.get(1).equals(curCheckpoints.get(1)));
                    }
                    prevCheckpoints = curCheckpoints;
                    allConsumedSeqs.addAll(extractSeqs(bucket));
                    totalRawEmits += bucket.size();

                    if (gen < 4) {
                        File genSpDir = new File(spRoot, "sp-gen" + gen);
                        genSpDir.mkdirs();
                        spPath = mc.stopWithSavepoint(jid, genSpDir.getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                                .get(60, TimeUnit.SECONDS);
                    } else {
                        mc.cancelJob(jid).get(30, TimeUnit.SECONDS);
                    }
                }
            }

            assertEquals("Total raw emits across 4 rolling generations must equal 80 (zero duplicates)", 80, totalRawEmits);
            assertEquals("Total unique records across 4 rolling generations must equal 80 (zero loss)", 80, allConsumedSeqs.size());
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    /**
     * Scenario C: Double runtime failover + mid-flight dynamic SplitShard.
     */
    @Test
    public void testC_DoubleRuntimeFailoverWithMidFlightSplitShard() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-dblfail-" + (System.currentTimeMillis() % 100000);
        File marker1 = Files.createTempFile("fail-marker-1-", ".flag").toFile();
        File marker2 = Files.createTempFile("fail-marker-2-", ".flag").toFile();
        marker1.delete();
        marker2.delete();

        try {
            logstore = createTempLogstore(client, project, "dblfail", 2);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, KEY_00_1F, "B1-S0", 1, 5);
            putBatch(client, project, logstore, KEY_80_FF, "B1-S1", 1, 5);
            Thread.sleep(1000);

            List<String> bucket = resetBucket("C-dblfail");
            try (MiniCluster mc = newMiniCluster(4)) {
                JobGraph jg = buildStreamingJobGraph(
                        endpoint, project, logstore, cg, startTs, 2, "C-dblfail", null,
                        new String[]{"B2-S0-3", "B3-S2-3"},
                        new String[]{marker1.getAbsolutePath(), marker2.getAbsolutePath()});
                JobID jid = mc.submitJob(jg).get(30, TimeUnit.SECONDS).getJobID();

                // Wait for B1 + committed checkpoints
                waitForUniqueSeqCount(bucket, 10, 45_000);
                waitForCheckpoints(client, project, logstore, cg, 2, 15_000);
                Thread.sleep(2500);

                // Write B2 -> triggers Failure #1 on B2-S0-3 -> Flink recovers and finishes B2
                putBatch(client, project, logstore, KEY_00_1F, "B2-S0", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B2-S1", 1, 5);
                waitForUniqueSeqCount(bucket, 20, 60_000);
                assertTrue("Failure #1 must have been triggered", marker1.exists());
                Thread.sleep(2500);

                // Dynamic SplitShard(0) -> Shard 2 & Shard 3 while job is running
                splitShardWithRetry(client, project, logstore, 0, "40000000000000000000000000000000", 4);
                Thread.sleep(2000);

                // Write B3 -> triggers Failure #2 right on new child Shard 2 (B3-S2-3)
                putBatch(client, project, logstore, KEY_00_1F, "B3-S2", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B3-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B3-S1", 1, 5);
                waitForUniqueSeqCount(bucket, 35, 60_000);
                assertTrue("Failure #2 must have been triggered on new child shard", marker2.exists());

                // Write B4 after double recovery to prove steady state
                putBatch(client, project, logstore, KEY_00_1F, "B4-S2", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B4-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B4-S1", 1, 5);
                waitForUniqueSeqCount(bucket, 50, 60_000);
                Thread.sleep(2000);
                mc.cancelJob(jid).get(30, TimeUnit.SECONDS);

                Set<String> uniqueSeqs = extractSeqs(bucket);
                long b1TotalEmits = bucket.stream().filter(s -> s.contains("|B1-")).count();
                System.out.printf("[C-double-failover-split] rawEmits=%d | unique=%d | b1Emits=%d%n",
                        bucket.size(), uniqueSeqs.size(), b1TotalEmits);

                assertEquals("All 50 unique records across B1..B4 must be delivered with zero loss", 50, uniqueSeqs.size());
                assertEquals("Already-checkpointed B1 must have zero replay across both failovers", 10, b1TotalEmits);
            }
        } finally {
            marker1.delete();
            marker2.delete();
            deleteQuietly(client, project, logstore, cg);
        }
    }

    /**
     * Scenario D: Offline SplitShard while job is stopped between Savepoint and Restore,
     * with unread tail records still sitting in parent Shard 0.
     */
    @Test
    public void testD_OfflineSplitShardDuringDowntimeDrainsParentTailAndExitsCleanly() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-offsplit-" + (System.currentTimeMillis() % 100000);
        File spRoot = Files.createTempDirectory("sp-offsplit").toFile();

        try {
            logstore = createTempLogstore(client, project, "offsplit", 2);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, KEY_00_1F, "B1-S0", 1, 5);
            putBatch(client, project, logstore, KEY_80_FF, "B1-S1", 1, 5);
            Thread.sleep(1000);

            List<String> run1 = resetBucket("D-run1");
            List<String> run2 = resetBucket("D-run2");
            List<String> run3 = resetBucket("D-run3");

            try (MiniCluster mc = newMiniCluster(4)) {
                // Job 1 consumes B1 then stops with SP1 (Shard 0 is still readwrite in SP1!)
                JobGraph jg1 = buildStreamingJobGraph(endpoint, project, logstore, cg, startTs, 2, "D-run1", null, null, null);
                JobID jid1 = mc.submitJob(jg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(run1, 10, 45_000);
                Thread.sleep(2500);
                String sp1 = mc.stopWithSavepoint(jid1, new File(spRoot, "sp1").getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                // WHILE JOB IS STOPPED:
                // 1) Write unread tail B15 into Shard 0 BEFORE splitting
                putBatch(client, project, logstore, KEY_00_1F, "B15-TAIL", 1, 5);
                Thread.sleep(1000);
                // 2) Split Shard 0 -> Shard 0 becomes readonly with B15-TAIL still unread, Shard 2 & 3 born!
                splitShardWithRetry(client, project, logstore, 0, "40000000000000000000000000000000", 4);
                Thread.sleep(2000);
                // 3) Write B2 into active shards 1, 2, 3
                putBatch(client, project, logstore, KEY_00_1F, "B2-S2", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B2-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B2-S1", 1, 5);
                Thread.sleep(1000);

                // Job 2 restores from SP1: must drain B15-TAIL from parent Shard 0, finish Shard 0, AND consume B2 from 1/2/3
                JobGraph jg2 = buildStreamingJobGraph(endpoint, project, logstore, cg, startTs, 2, "D-run2", sp1, null, null);
                JobID jid2 = mc.submitJob(jg2).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(run2, 20, 60_000);
                Thread.sleep(3000);

                long run2B1 = run2.stream().filter(s -> s.contains("|B1-")).count();
                long run2Tail = run2.stream().filter(s -> s.contains("|B15-TAIL")).count();
                long run2B2 = run2.stream().filter(s -> s.contains("|B2-")).count();
                assertEquals("Job2 must NOT re-consume B1", 0, run2B1);
                assertEquals("Job2 must drain all 5 unread tail records from parent readonly Shard 0", 5, run2Tail);
                assertEquals("Job2 must consume all 15 B2 records from active shards 1, 2, 3", 15, run2B2);

                // Chain SP2 -> Job 3: parent Shard 0 must NOT be re-initialized
                String sp2 = mc.stopWithSavepoint(jid2, new File(spRoot, "sp2").getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                putBatch(client, project, logstore, KEY_00_1F, "B3-S2", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B3-S3", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B3-S1", 1, 5);
                Thread.sleep(1000);

                JobGraph jg3 = buildStreamingJobGraph(endpoint, project, logstore, cg, startTs, 2, "D-run3", sp2, null, null);
                JobID jid3 = mc.submitJob(jg3).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(run3, 15, 60_000);
                Thread.sleep(3000);
                mc.cancelJob(jid3).get(30, TimeUnit.SECONDS);

                long run3Old = run3.stream()
                        .filter(s -> s.contains("|B1-") || s.contains("|B15-") || s.contains("|B2-"))
                        .count();
                long run3B3 = run3.stream().filter(s -> s.contains("|B3-")).count();
                System.out.printf("[D-offline-split] Run1=%d | Run2=%d (tail=%d, B2=%d) | Run3=%d (B3=%d, old=%d)%n",
                        run1.size(), run2.size(), run2Tail, run2B2, run3.size(), run3B3, run3Old);

                assertEquals("Job3 must NOT re-consume B1/B15/B2 (parent Shard 0 must stay finished)", 0, run3Old);
                assertEquals("Job3 must consume exact 15 B3 records", 15, run3B3);
            }
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    /**
     * Scenario E: Concurrent live Streaming Job (with mid-way Savepoint restore) +
     * Bounded stop.time Backfill Job running simultaneously on the same 4-shard Logstore.
     */
    @Test
    public void testE_ConcurrentStreamingAndBoundedBackfillOnSameLogstore() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cgStream = "cg-stream-" + (System.currentTimeMillis() % 100000);
        File spDir = Files.createTempDirectory("sp-concurrent").toFile();

        try {
            logstore = createTempLogstore(client, project, "concurrent", 4);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, KEY_00_1F, "B1-A", 1, 5);
            putBatch(client, project, logstore, KEY_40_7F, "B1-B", 1, 5);
            putBatch(client, project, logstore, KEY_80_FF, "B1-C", 1, 5);
            Thread.sleep(3000);
            int stopTs = (int) (System.currentTimeMillis() / 1000L) - 1;
            Thread.sleep(2000);

            List<String> streamRun1 = resetBucket("E-stream1");
            List<String> streamRun2 = resetBucket("E-stream2");
            List<String> boundedRun = resetBucket("E-bounded");

            try (MiniCluster mc = newMiniCluster(6)) {
                // Start live streaming job (p=2)
                JobGraph streamJg1 = buildStreamingJobGraph(endpoint, project, logstore, cgStream, startTs, 2, "E-stream1", null, null, null);
                JobID streamJid1 = mc.submitJob(streamJg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForUniqueSeqCount(streamRun1, 15, 45_000);

                // Write B2 AFTER stopTs while streaming job is running
                putBatch(client, project, logstore, KEY_00_1F, "B2-A", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B2-B", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B2-C", 1, 5);
                waitForUniqueSeqCount(streamRun1, 30, 45_000);

                // Launch bounded backfill job (p=3, stopTime=stopTs) CONCURRENTLY against the same logstore
                Properties boundedProps = new Properties();
                boundedProps.setProperty(ConfigConstants.LOG_CHECKPOINT_MODE, CheckpointMode.DISABLED.name());
                boundedProps.setProperty(ConfigConstants.LOG_MAX_NUMBER_PER_FETCH, "10");
                boundedProps.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "200");

                AliyunLogSource<String> boundedSource = AliyunLogSource.<String>builder()
                        .setProject(project)
                        .setLogStore(logstore)
                        .setEndpoint(endpoint)
                        .setCredentialsProviderFactory(new EnvStsCredentialsProviderFactory())
                        .setStartingPosition(String.valueOf(startTs))
                        .setStopTime(stopTs)
                        .setProperties(boundedProps)
                        .setDeserializer(new SeqDeserializer())
                        .build();

                StreamExecutionEnvironment boundedEnv = StreamExecutionEnvironment.getExecutionEnvironment();
                boundedEnv.setParallelism(3);
                boundedEnv.fromSource(boundedSource, WatermarkStrategy.noWatermarks(), "sls-bounded")
                        .addSink(new BucketSink("E-bounded"));
                JobID boundedJid = mc.submitJob(boundedEnv.getStreamGraph().getJobGraph())
                        .get(30, TimeUnit.SECONDS).getJobID();

                // Simultaneously stop streaming job with Savepoint, write B3, and restore streaming job
                String sp = mc.stopWithSavepoint(streamJid1, spDir.getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                putBatch(client, project, logstore, KEY_00_1F, "B3-A", 1, 5);
                putBatch(client, project, logstore, KEY_40_7F, "B3-B", 1, 5);
                putBatch(client, project, logstore, KEY_80_FF, "B3-C", 1, 5);

                JobGraph streamJg2 = buildStreamingJobGraph(endpoint, project, logstore, cgStream, startTs, 2, "E-stream2", sp, null, null);
                JobID streamJid2 = mc.submitJob(streamJg2).get(30, TimeUnit.SECONDS).getJobID();

                // Wait for bounded job to finish automatically AND streaming job 2 to consume B3
                JobResult boundedResult = mc.requestJobResult(boundedJid).get(60, TimeUnit.SECONDS);
                assertTrue("Bounded backfill job must finish cleanly", boundedResult.isSuccess());

                waitForUniqueSeqCount(streamRun2, 15, 60_000);
                Thread.sleep(3000);
                mc.cancelJob(streamJid2).get(30, TimeUnit.SECONDS);

                long boundedB1 = boundedRun.stream().filter(s -> s.contains("|B1-")).count();
                long boundedAfterStop = boundedRun.stream().filter(s -> s.contains("|B2-") || s.contains("|B3-")).count();
                long stream2Old = streamRun2.stream().filter(s -> s.contains("|B1-") || s.contains("|B2-")).count();
                long stream2B3 = streamRun2.stream().filter(s -> s.contains("|B3-")).count();

                System.out.printf("[E-concurrent] Stream1=%d | Stream2=%d (B3=%d, old=%d) | Bounded=%d (B1=%d, afterStop=%d)%n",
                        streamRun1.size(), streamRun2.size(), stream2B3, stream2Old,
                        boundedRun.size(), boundedB1, boundedAfterStop);

                assertEquals("Bounded job must consume exact 15 B1 records", 15, boundedB1);
                assertEquals("Bounded job must consume 0 records after stopTs", 0, boundedAfterStop);
                assertEquals("Streaming job 2 must NOT re-consume B1/B2", 0, stream2Old);
                assertEquals("Streaming job 2 must consume exact 15 B3 records", 15, stream2B3);
            }
        } finally {
            deleteQuietly(client, project, logstore, cgStream);
        }
    }
}
