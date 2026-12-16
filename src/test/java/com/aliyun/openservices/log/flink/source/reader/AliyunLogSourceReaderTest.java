package com.aliyun.openservices.log.flink.source.reader;

import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.model.MemoryLimiter;
import com.aliyun.openservices.log.flink.model.PullLogsResult;
import com.aliyun.openservices.log.flink.source.deserialization.AliyunLogDeserializationSchema;
import com.aliyun.openservices.log.flink.source.event.ShardReadOnlyEvent;
import com.aliyun.openservices.log.flink.source.reader.fetcher.AliyunLogSourceFetcherManager;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.RetryPolicy;
import com.aliyun.openservices.log.http.client.ClientConfiguration;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.groups.SourceReaderMetricGroup;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.util.Collector;
import org.apache.flink.util.UserCodeClassLoader;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.SortedMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AliyunLogSourceReaderTest {

    @Test
    public void testPendingCheckpointsConcurrentAccessIsThreadSafe() throws Exception {
        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_CONSUMERGROUP, "test-cg");
        props.setProperty(ConfigConstants.LOG_CHECKPOINT_MODE, "ON_CHECKPOINTS");

        LogClientProxy fakeClient = createFakeClient();
        AliyunLogSourceFetcherManager fetcherManager = new AliyunLogSourceFetcherManager(
                () -> new AliyunLogSplitReader(fakeClient, "test-project", "test-cg", props, null),
                new Configuration()) {
            @Override
            public void addSplits(List<AliyunLogSourceSplit> splitsToAdd) {
                // Avoid spawning real fetcher threads in this unit test
            }
        };

        AliyunLogSourceReader<String> reader = new AliyunLogSourceReader<>(
                new StubSourceReaderContext(),
                fakeClient,
                "test-project",
                new NoOpDeserializer(),
                props,
                fetcherManager);

        try {
            AliyunLogSourceSplit split = new AliyunLogSourceSplit(
                    new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null);
            reader.addSplits(Collections.singletonList(split));

            int iterations = 2000;
            CountDownLatch startLatch = new CountDownLatch(1);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            ExecutorService executor = Executors.newFixedThreadPool(3);

            try {
                Future<?> snapshotTask = executor.submit(() -> {
                    try {
                        startLatch.await();
                        for (long id = 1; id <= iterations; id++) {
                            reader.snapshotState(id);
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });

                Future<?> cleanupTask = executor.submit(() -> {
                    try {
                        startLatch.await();
                        for (long id = 1; id <= iterations; id++) {
                            reader.removeAllOffsetsToCommitUpToCheckpoint(id);
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });

                Future<?> abortTask = executor.submit(() -> {
                    try {
                        startLatch.await();
                        for (long id = 1; id <= iterations; id += 2) {
                            reader.notifyCheckpointAborted(id);
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                });

                startLatch.countDown();
                snapshotTask.get(15, TimeUnit.SECONDS);
                cleanupTask.get(15, TimeUnit.SECONDS);
                abortTask.get(15, TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
            }

            assertNull("Concurrent pendingCheckpoints operations must not fail", failure.get());

            // Verify cache size cap (<= 10)
            for (long id = iterations + 1; id <= iterations + 25; id++) {
                reader.snapshotState(id);
            }
            Field pendingField = AliyunLogSourceReader.class.getDeclaredField("pendingCheckpoints");
            pendingField.setAccessible(true);
            @SuppressWarnings("unchecked")
            SortedMap<Long, Map<AliyunLogSourceSplit, String>> pending =
                    (SortedMap<Long, Map<AliyunLogSourceSplit, String>>) pendingField.get(reader);
            assertEquals(10, pending.size());
            assertEquals(Long.valueOf(iterations + 16), pending.firstKey());
            assertEquals(Long.valueOf(iterations + 25), pending.lastKey());
        } finally {
            reader.close();
        }
    }

    @Test
    public void testHandleShardReadOnlyEventPreservesReadOnlyInSnapshot() throws Exception {
        Properties props = new Properties();
        LogClientProxy fakeClient = createFakeClient();
        AliyunLogSourceFetcherManager fetcherManager = new AliyunLogSourceFetcherManager(
                () -> new AliyunLogSplitReader(fakeClient, "test-project", null, props, null),
                new Configuration()) {
            @Override
            public void addSplits(List<AliyunLogSourceSplit> splitsToAdd) {
                // Avoid spawning real fetcher threads in this unit test
            }
        };

        AliyunLogSourceReader<String> reader = new AliyunLogSourceReader<>(
                new StubSourceReaderContext(),
                fakeClient,
                "test-project",
                new NoOpDeserializer(),
                props,
                fetcherManager);

        try {
            AliyunLogSourceSplit split = new AliyunLogSourceSplit(
                    new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-1", null);
            reader.addSplits(Collections.singletonList(split));

            reader.handleSourceEvents(new ShardReadOnlyEvent("test-store$0"));

            List<AliyunLogSourceSplit> snapshot = reader.snapshotState(1L);
            assertEquals(1, snapshot.size());
            assertTrue(snapshot.get(0).isReadOnly());
        } finally {
            reader.close();
        }
    }

    private static LogClientProxy createFakeClient() {
        return new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration());
    }

    private static final class NoOpDeserializer implements AliyunLogDeserializationSchema<String> {
        @Override
        public void deserialize(PullLogsResult record, Collector<String> out) {
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }

    private static final class StubSourceReaderContext implements SourceReaderContext {
        @Override
        public SourceReaderMetricGroup metricGroup() {
            return UnregisteredMetricsGroup.createSourceReaderMetricGroup();
        }

        @Override
        public Configuration getConfiguration() {
            return new Configuration();
        }

        @Override
        public String getLocalHostName() {
            return "localhost";
        }

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public void sendSplitRequest() {
        }

        @Override
        public void sendSourceEventToCoordinator(SourceEvent sourceEvent) {
        }

        @Override
        public UserCodeClassLoader getUserCodeClassLoader() {
            return null;
        }

        @Override
        public int currentParallelism() {
            return 1;
        }
    }
}
