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
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.util.Collector;
import org.junit.Assume;
import org.junit.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end tests against a live SLS project verifying FLIP-27 AliyunLogSource
 * across savepoint restore, rescaling, runtime exception failover, hard-kill
 * externalized checkpoint restore, and dynamic shard splitting.
 */
public class AliyunLogSourceRestoreAndFailoverIT {

    private static final List<String> RUN1_RECORDS = new CopyOnWriteArrayList<>();
    private static final List<String> RUN2_RECORDS = new CopyOnWriteArrayList<>();

    private static final String SHARD0_KEY = "00000000000000000000000000000000";
    private static final String SHARD1_KEY = "80000000000000000000000000000000";
    private static final String SHARD0_LOW_CHILD_KEY = "10000000000000000000000000000000";
    private static final String SHARD0_HIGH_CHILD_KEY = "60000000000000000000000000000000";

    private static String decodeCursor(String c) {
        if (c == null || c.isEmpty()) {
            return "null";
        }
        try {
            return new String(Base64.getDecoder().decode(c), StandardCharsets.UTF_8);
        } catch (Exception e) {
            return c;
        }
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
            String cur = decodeCursor(record.getCursor());
            for (LogGroupData data : record.getLogGroupList()) {
                FastLogGroup group = data.GetFastLogGroup();
                for (int i = 0; i < group.getLogsCount(); i++) {
                    FastLog log = group.getLogs(i);
                    for (int j = 0; j < log.getContentsCount(); j++) {
                        FastLogContent c = log.getContents(j);
                        if ("seq".equals(c.getKey())) {
                            out.collect("S" + shard + "|" + c.getValue() + "|cur=" + cur);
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

    private static class CollectingSink implements SinkFunction<String> {
        private static final long serialVersionUID = 1L;
        private final int runId;

        CollectingSink(int runId) {
            this.runId = runId;
        }

        @Override
        public void invoke(String value, Context context) {
            if (runId == 1) {
                RUN1_RECORDS.add(value);
            } else {
                RUN2_RECORDS.add(value);
            }
        }
    }

    private static class FailOnceOnPrefixMap extends RichMapFunction<String, String> {
        private static final long serialVersionUID = 1L;
        private final String triggerPrefix;
        private final String markerPath;

        FailOnceOnPrefixMap(String triggerPrefix, String markerPath) {
            this.triggerPrefix = triggerPrefix;
            this.markerPath = markerPath;
        }

        @Override
        public String map(String value) throws Exception {
            if (value.contains("|" + triggerPrefix) && !Files.exists(Paths.get(markerPath))) {
                Files.write(Paths.get(markerPath), "failed".getBytes(StandardCharsets.UTF_8));
                throw new RuntimeException("Simulated abnormal task failover on " + value);
            }
            return value;
        }
    }

    private static Client createClient() {
        Assume.assumeTrue("Set -Daliyun.sls.restore.it=true to run live SLS E2E tests",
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

    private static String createTempLogstore(Client client, String project, String suffix) throws Exception {
        String logstore = "flink-e2e-" + suffix + "-" + (System.currentTimeMillis() % 100000);
        client.CreateLogStore(project, new LogStore(logstore, 1, 2));
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                List<Shard> shards = client.ListShard(project, logstore).GetShards();
                if (shards != null && shards.size() == 2) {
                    return logstore;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(1000);
        }
        throw new RuntimeException("Timed out waiting for logstore " + logstore);
    }

    private static void deleteQuietly(Client client, String project, String logstore, String cg) {
        if (cg != null) {
            try {
                client.DeleteConsumerGroup(project, logstore, cg);
            } catch (Exception ignored) {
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
            item.PushBack("seq", String.format("%s-%02d", prefix, i));
            items.add(item);
        }
        client.PutLogs(new PutLogsRequest(project, logstore, "e2e", "mc", items, hashKey));
    }

    private static Map<Integer, Long> getCheckpoints(Client client, String project, String logstore, String cg, int shardCount) {
        Map<Integer, Long> map = new HashMap<>();
        for (int s = 0; s < shardCount; s++) {
            try {
                ConsumerGroupCheckPointResponse resp = client.GetCheckPoint(project, logstore, cg, s);
                for (ConsumerGroupShardCheckPoint cp : resp.getCheckPoints()) {
                    String decoded = decodeCursor(cp.getCheckPoint());
                    if (decoded != null && !"null".equals(decoded) && !decoded.isEmpty()) {
                        map.put(cp.getShard(), Long.parseLong(decoded));
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return map;
    }

    private static void waitForCount(List<String> list, int expected, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (list.size() < expected && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
    }

    private static void waitForCheckpoints(Client client, String project, String logstore, String cg, int shardCount, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            Map<Integer, Long> cps = getCheckpoints(client, project, logstore, cg, shardCount);
            if (cps.size() >= shardCount) {
                return;
            }
            Thread.sleep(500);
        }
    }

    private static JobGraph buildJobGraph(
            String endpoint,
            String project,
            String logstore,
            String cg,
            int startTs,
            int parallelism,
            int runId,
            String savepointPath,
            String checkpointDir,
            String failOncePrefix,
            String failMarkerPath) {
        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_CHECKPOINT_MODE, CheckpointMode.ON_CHECKPOINTS.name());
        props.setProperty(ConfigConstants.LOG_MAX_NUMBER_PER_FETCH, "10");
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "200");
        props.setProperty(ConfigConstants.LOG_SHARDS_DISCOVERY_INTERVAL_MILLIS, "2000");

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

        Configuration envCfg = new Configuration();
        if (checkpointDir != null) {
            envCfg.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, new File(checkpointDir).toURI().toString());
            envCfg.set(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                    ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(envCfg);
        env.setParallelism(parallelism);
        env.enableCheckpointing(2000);
        if (failOncePrefix != null) {
            env.setRestartStrategy(RestartStrategies.fixedDelayRestart(2, Time.seconds(1)));
        }

        DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "sls-source")
                .uid("sls-source-uid");
        if (failOncePrefix != null) {
            stream = stream.map(new FailOnceOnPrefixMap(failOncePrefix, failMarkerPath)).uid("fail-map-uid");
        }
        stream.addSink(new CollectingSink(runId)).uid("sink-uid");

        JobGraph jg = env.getStreamGraph().getJobGraph();
        if (savepointPath != null) {
            jg.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(savepointPath, false));
        }
        return jg;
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

    private static Set<String> extractSeqs(List<String> records) {
        Set<String> seqs = new HashSet<>();
        for (String r : records) {
            String[] parts = r.split("\\|");
            if (parts.length >= 2) {
                seqs.add(parts[1]);
            }
        }
        return seqs;
    }

    private void runSavepointRestoreScenario(String label, int p1, int p2) throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-" + label + "-" + (System.currentTimeMillis() % 100000);
        File spDir = Files.createTempDirectory("sp-" + label).toFile();

        try {
            logstore = createTempLogstore(client, project, label);
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, SHARD0_KEY, "B1-S0", 1, 5);
            putBatch(client, project, logstore, SHARD1_KEY, "B1-S1", 1, 5);
            Thread.sleep(1000);
            putBatch(client, project, logstore, SHARD0_KEY, "B2-S0", 6, 10);
            putBatch(client, project, logstore, SHARD1_KEY, "B2-S1", 6, 10);
            Thread.sleep(1000);

            RUN1_RECORDS.clear();
            RUN2_RECORDS.clear();

            try (MiniCluster mc = newMiniCluster(Math.max(p1, p2) + 2)) {
                JobGraph jg1 = buildJobGraph(endpoint, project, logstore, cg, startTs, p1, 1, null, null, null, null);
                JobID jid1 = mc.submitJob(jg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN1_RECORDS, 20, 60_000);
                assertEquals(label + " Job1 should consume 20 B1+B2 records", 20, RUN1_RECORDS.size());
                waitForCheckpoints(client, project, logstore, cg, 2, 15_000);
                Map<Integer, Long> cpBeforeSp = getCheckpoints(client, project, logstore, cg, 2);

                String spPath = mc.stopWithSavepoint(jid1, spDir.getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                putBatch(client, project, logstore, SHARD0_KEY, "B3-S0", 11, 15);
                putBatch(client, project, logstore, SHARD1_KEY, "B3-S1", 11, 15);
                Thread.sleep(1000);

                JobGraph jg2 = buildJobGraph(endpoint, project, logstore, cg, startTs, p2, 2, spPath, null, null, null);
                JobID jid2 = mc.submitJob(jg2).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN2_RECORDS, 10, 60_000);
                // Keep running for 4s to confirm no delayed overwrite / re-consumption occurs
                Thread.sleep(4000);
                Map<Integer, Long> cpAfterRestore = getCheckpoints(client, project, logstore, cg, 2);
                mc.cancelJob(jid2).get(30, TimeUnit.SECONDS);

                long oldReconsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B1-") || s.contains("|B2-")).count();
                long newConsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B3-")).count();
                System.out.printf("[%s] p=%d->%d | Job1=%d | Job2=%d (B3=%d, oldReconsumed=%d) | cpBefore=%s | cpAfter=%s%n",
                        label, p1, p2, RUN1_RECORDS.size(), RUN2_RECORDS.size(), newConsumed, oldReconsumed, cpBeforeSp, cpAfterRestore);

                assertEquals(label + ": must NOT re-consume B1/B2", 0, oldReconsumed);
                assertEquals(label + ": must consume exactly 10 B3 records", 10, newConsumed);
                assertEquals(label + ": total Job2 records must be 10", 10, RUN2_RECORDS.size());
                for (Map.Entry<Integer, Long> e : cpBeforeSp.entrySet()) {
                    Long after = cpAfterRestore.get(e.getKey());
                    assertNotNull(label + ": checkpoint missing after restore for shard " + e.getKey(), after);
                    assertTrue(label + ": checkpoint rolled back on shard " + e.getKey(), after >= e.getValue());
                }
            }
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    @Test
    public void test1_SavepointRestoreSameParallelism() throws Exception {
        runSavepointRestoreScenario("sp-2to2", 2, 2);
    }

    @Test
    public void test2_SavepointRestoreScaleDown() throws Exception {
        runSavepointRestoreScenario("sp-2to1", 2, 1);
    }

    @Test
    public void test3_SavepointRestoreScaleUp() throws Exception {
        runSavepointRestoreScenario("sp-2to4", 2, 4);
    }

    @Test
    public void test4_AbnormalRuntimeExceptionFailoverFromCheckpoint() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-failover-" + (System.currentTimeMillis() % 100000);
        File marker = new File(System.getProperty("java.io.tmpdir"), "failover-marker-" + System.nanoTime());

        try {
            logstore = createTempLogstore(client, project, "failover");
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            // Write B1 (10 records across 2 shards)
            putBatch(client, project, logstore, SHARD0_KEY, "B1-S0", 1, 5);
            putBatch(client, project, logstore, SHARD1_KEY, "B1-S1", 1, 5);
            Thread.sleep(1000);

            RUN1_RECORDS.clear();
            try (MiniCluster mc = newMiniCluster(4)) {
                // Job will throw RuntimeException once when seeing B2, triggering automatic Flink failover
                JobGraph jg = buildJobGraph(endpoint, project, logstore, cg, startTs, 2, 1, null, null,
                        "B2-S0-06", marker.getAbsolutePath());
                JobID jid = mc.submitJob(jg).get(30, TimeUnit.SECONDS).getJobID();

                // Wait for B1 (10 records) + at least 2 checkpoints committed so B1 is safely checkpointed
                waitForCount(RUN1_RECORDS, 10, 60_000);
                waitForCheckpoints(client, project, logstore, cg, 2, 15_000);
                Thread.sleep(3000);
                int b1CountBeforeFailover = (int) RUN1_RECORDS.stream().filter(s -> s.contains("|B1-")).count();
                assertEquals("B1 count before failover", 10, b1CountBeforeFailover);

                // Write B2 -> triggers intentional crash & Flink failover recovery!
                putBatch(client, project, logstore, SHARD0_KEY, "B2-S0", 6, 10);
                putBatch(client, project, logstore, SHARD1_KEY, "B2-S1", 6, 10);

                // Wait for failure marker to be created and recovery to consume B2
                long deadline = System.currentTimeMillis() + 60_000;
                while ((!marker.exists() || extractSeqs(RUN1_RECORDS).size() < 20)
                        && System.currentTimeMillis() < deadline) {
                    Thread.sleep(300);
                }
                assertTrue("Intentional failover must have triggered", marker.exists());

                // Write B3 after failover recovery
                putBatch(client, project, logstore, SHARD0_KEY, "B3-S0", 11, 15);
                putBatch(client, project, logstore, SHARD1_KEY, "B3-S1", 11, 15);
                deadline = System.currentTimeMillis() + 60_000;
                while (extractSeqs(RUN1_RECORDS).size() < 30 && System.currentTimeMillis() < deadline) {
                    Thread.sleep(300);
                }
                Thread.sleep(3000);
                mc.cancelJob(jid).get(30, TimeUnit.SECONDS);

                long b1Total = RUN1_RECORDS.stream().filter(s -> s.contains("|B1-")).count();
                Set<String> uniqueSeqs = extractSeqs(RUN1_RECORDS);
                System.out.printf("[runtime-failover] totalEmits=%d | uniqueSeqs=%d | b1Total=%d (expected 10, zero B1 replay)%n",
                        RUN1_RECORDS.size(), uniqueSeqs.size(), b1Total);

                assertEquals("All 30 unique records (B1+B2+B3) must be consumed", 30, uniqueSeqs.size());
                assertEquals("Checkpointed B1 records must NOT be replayed after failover", 10, b1Total);
            }
        } finally {
            Files.deleteIfExists(marker.toPath());
            deleteQuietly(client, project, logstore, cg);
        }
    }

    @Test
    public void test5_HardCancelAndExternalizedCheckpointRestore() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-extcp-" + (System.currentTimeMillis() % 100000);
        File cpDir = Files.createTempDirectory("flink-extcp").toFile();

        try {
            logstore = createTempLogstore(client, project, "extcp");
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, SHARD0_KEY, "B1-S0", 1, 5);
            putBatch(client, project, logstore, SHARD1_KEY, "B1-S1", 1, 5);
            Thread.sleep(1000);
            putBatch(client, project, logstore, SHARD0_KEY, "B2-S0", 6, 10);
            putBatch(client, project, logstore, SHARD1_KEY, "B2-S1", 6, 10);
            Thread.sleep(1000);

            RUN1_RECORDS.clear();
            RUN2_RECORDS.clear();

            try (MiniCluster mc = newMiniCluster(4)) {
                JobGraph jg1 = buildJobGraph(endpoint, project, logstore, cg, startTs, 2, 1, null,
                        cpDir.getAbsolutePath(), null, null);
                JobID jid1 = mc.submitJob(jg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN1_RECORDS, 20, 30_000);
                waitForCheckpoints(client, project, logstore, cg, 2, 15_000);
                // Wait for another externalized checkpoint after all 20 records are consumed
                Thread.sleep(3000);

                // Simulate abrupt JM/job crash via hard cancel (no graceful stopWithSavepoint)
                mc.cancelJob(jid1).get(30, TimeUnit.SECONDS);
                Thread.sleep(1000);

                // Find latest externalized checkpoint metadata directory
                Path latestCpDir;
                try (Stream<Path> walk = Files.walk(cpDir.toPath())) {
                    latestCpDir = walk
                            .filter(p -> p.getFileName().toString().equals("_metadata"))
                            .map(Path::getParent)
                            .max(Comparator.comparingLong(p -> p.toFile().lastModified()))
                            .orElse(null);
                }
                assertNotNull("Expected an externalized checkpoint _metadata directory", latestCpDir);

                putBatch(client, project, logstore, SHARD0_KEY, "B3-S0", 11, 15);
                putBatch(client, project, logstore, SHARD1_KEY, "B3-S1", 11, 15);
                Thread.sleep(1000);

                // Restore brand new job from the retained externalized checkpoint
                JobGraph jg2 = buildJobGraph(endpoint, project, logstore, cg, startTs, 2, 2,
                        latestCpDir.toUri().toString(), cpDir.getAbsolutePath(), null, null);
                JobID jid2 = mc.submitJob(jg2).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN2_RECORDS, 10, 30_000);
                Thread.sleep(4000);
                mc.cancelJob(jid2).get(30, TimeUnit.SECONDS);

                long oldReconsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B1-") || s.contains("|B2-")).count();
                long newConsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B3-")).count();
                System.out.printf("[ext-cp-restore] cp=%s | Job1=%d | Job2=%d (B3=%d, oldReconsumed=%d)%n",
                        latestCpDir.getFileName(), RUN1_RECORDS.size(), RUN2_RECORDS.size(), newConsumed, oldReconsumed);

                assertEquals("Externalized CP restore must NOT re-consume B1/B2", 0, oldReconsumed);
                assertEquals("Externalized CP restore must consume exactly 10 B3 records", 10, newConsumed);
            }
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    @Test
    public void test6_DynamicSplitShardDiscoveryAndSavepointRestore() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;
        String cg = "cg-split-" + (System.currentTimeMillis() % 100000);
        File spDir = Files.createTempDirectory("sp-split").toFile();

        try {
            logstore = createTempLogstore(client, project, "split");
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, SHARD0_KEY, "B1-S0", 1, 5);
            putBatch(client, project, logstore, SHARD1_KEY, "B1-S1", 1, 5);
            Thread.sleep(1000);

            RUN1_RECORDS.clear();
            RUN2_RECORDS.clear();

            try (MiniCluster mc = newMiniCluster(4)) {
                JobGraph jg1 = buildJobGraph(endpoint, project, logstore, cg, startTs, 2, 1, null, null, null, null);
                JobID jid1 = mc.submitJob(jg1).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN1_RECORDS, 10, 30_000);

                // Dynamically split Shard 0 -> Shard 2 (00..3f) + Shard 3 (40..7f)
                client.SplitShard(project, logstore, 0, "40000000000000000000000000000000");
                long splitDeadline = System.currentTimeMillis() + 30_000;
                while (client.ListShard(project, logstore).GetShards().size() < 4
                        && System.currentTimeMillis() < splitDeadline) {
                    Thread.sleep(500);
                }
                Thread.sleep(2000);

                // Write B2 into the newly split child shards (Shard 2 and Shard 3) + Shard 1
                putBatch(client, project, logstore, SHARD0_LOW_CHILD_KEY, "B2-S2", 6, 10);
                putBatch(client, project, logstore, SHARD0_HIGH_CHILD_KEY, "B2-S3", 6, 10);
                putBatch(client, project, logstore, SHARD1_KEY, "B2-S1", 6, 10);

                // Job 1 must discover the new child shards and consume all 15 B2 records (total 25)
                waitForCount(RUN1_RECORDS, 25, 60_000);
                assertEquals("Job1 must consume 10 B1 + 15 B2 across split shards", 25, RUN1_RECORDS.size());
                Thread.sleep(3000);

                String spPath = mc.stopWithSavepoint(jid1, spDir.getAbsolutePath(), false, SavepointFormatType.CANONICAL)
                        .get(60, TimeUnit.SECONDS);

                // Write B3 across all 3 active shards (Shard 1, 2, 3) -> 15 new records
                putBatch(client, project, logstore, SHARD0_LOW_CHILD_KEY, "B3-S2", 11, 15);
                putBatch(client, project, logstore, SHARD0_HIGH_CHILD_KEY, "B3-S3", 11, 15);
                putBatch(client, project, logstore, SHARD1_KEY, "B3-S1", 11, 15);
                Thread.sleep(1000);

                JobGraph jg2 = buildJobGraph(endpoint, project, logstore, cg, startTs, 2, 2, spPath, null, null, null);
                JobID jid2 = mc.submitJob(jg2).get(30, TimeUnit.SECONDS).getJobID();
                waitForCount(RUN2_RECORDS, 15, 60_000);
                Thread.sleep(4000);
                mc.cancelJob(jid2).get(30, TimeUnit.SECONDS);

                long oldReconsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B1-") || s.contains("|B2-")).count();
                long newConsumed = RUN2_RECORDS.stream().filter(s -> s.contains("|B3-")).count();
                System.out.printf("[split-shard-sp] Job1=%d | Job2=%d (B3=%d, oldReconsumed=%d)%n",
                        RUN1_RECORDS.size(), RUN2_RECORDS.size(), newConsumed, oldReconsumed);

                assertEquals("Split-shard savepoint restore must NOT re-consume B1/B2", 0, oldReconsumed);
                assertEquals("Split-shard savepoint restore must consume exactly 15 B3 records", 15, newConsumed);
            }
        } finally {
            deleteQuietly(client, project, logstore, cg);
        }
    }

    @Test
    public void test7_BoundedStopTimeAutoFinishesJob() throws Exception {
        Client client = createClient();
        String endpoint = System.getenv("SLS_ENDPOINT");
        String project = System.getenv("SLS_PROJECT");
        String logstore = null;

        try {
            logstore = createTempLogstore(client, project, "bounded");
            int startTs = (int) (System.currentTimeMillis() / 1000L) - 5;

            putBatch(client, project, logstore, SHARD0_KEY, "B1-S0", 1, 5);
            putBatch(client, project, logstore, SHARD1_KEY, "B1-S1", 1, 5);
            // Wait so SLS server receive time advances past B1 before recording stopTs
            Thread.sleep(3000);
            int stopTs = (int) (System.currentTimeMillis() / 1000L) - 1;
            Thread.sleep(2000);

            // Write B2 strictly after stopTs -> must NOT be consumed by bounded source
            putBatch(client, project, logstore, SHARD0_KEY, "B2-S0", 6, 10);
            putBatch(client, project, logstore, SHARD1_KEY, "B2-S1", 6, 10);
            Thread.sleep(1000);

            RUN1_RECORDS.clear();

            Properties props = new Properties();
            props.setProperty(ConfigConstants.LOG_CHECKPOINT_MODE, CheckpointMode.DISABLED.name());
            props.setProperty(ConfigConstants.LOG_MAX_NUMBER_PER_FETCH, "10");
            props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "200");

            AliyunLogSource<String> boundedSource = AliyunLogSource.<String>builder()
                    .setProject(project)
                    .setLogStore(logstore)
                    .setEndpoint(endpoint)
                    .setCredentialsProviderFactory(new EnvStsCredentialsProviderFactory())
                    .setStartingPosition(String.valueOf(startTs))
                    .setStopTime(stopTs)
                    .setProperties(props)
                    .setDeserializer(new SeqDeserializer())
                    .build();

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            // Parallelism 3 > 2 shards so one reader has 0 splits and must still finish via NoMoreSplits
            env.setParallelism(3);
            env.fromSource(boundedSource, WatermarkStrategy.noWatermarks(), "sls-bounded-source")
                    .addSink(new CollectingSink(1));

            try (MiniCluster mc = newMiniCluster(4)) {
                JobGraph jg = env.getStreamGraph().getJobGraph();
                JobID jid = mc.submitJob(jg).get(30, TimeUnit.SECONDS).getJobID();
                // Bounded job must finish automatically without manual cancel
                org.apache.flink.runtime.jobmaster.JobResult result =
                        mc.requestJobResult(jid).get(60, TimeUnit.SECONDS);
                assertTrue("Bounded job must finish cleanly without failure", result.isSuccess());
            }

            long b1Count = RUN1_RECORDS.stream().filter(s -> s.contains("|B1-")).count();
            long b2Count = RUN1_RECORDS.stream().filter(s -> s.contains("|B2-")).count();
            System.out.printf("[bounded-stop-time] total=%d (B1=%d, B2=%d)%n",
                    RUN1_RECORDS.size(), b1Count, b2Count);

            assertEquals("Bounded job must consume all 10 B1 records", 10, b1Count);
            assertEquals("Bounded job must NOT consume B2 records after stop.time", 0, b2Count);
        } finally {
            deleteQuietly(client, project, logstore, null);
        }
    }
}
