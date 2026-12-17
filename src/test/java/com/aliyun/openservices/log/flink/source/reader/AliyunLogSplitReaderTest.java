package com.aliyun.openservices.log.flink.source.reader;

import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.model.MemoryLimiter;
import com.aliyun.openservices.log.flink.model.PullLogsResult;
import com.aliyun.openservices.log.flink.source.reader.fetcher.AliyunLogSourceFetcherManager;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.RetryPolicy;
import com.aliyun.openservices.log.http.client.ClientConfiguration;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AliyunLogSplitReaderTest {

    @Test
    public void testHandleSplitsChangesIgnoresDuplicateActiveSplit() throws Exception {
        AliyunLogSplitReader reader = new AliyunLogSplitReader(
                null, "test-project", null, new Properties(), null);

        AliyunLogSourceSplit restoredSplit = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "latest-cursor", null);
        AliyunLogSourceSplit duplicateStaleSplit = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "stale-initial-cursor", null);

        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(restoredSplit)));
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(duplicateStaleSplit)));

        Field activeSplitField = AliyunLogSplitReader.class.getDeclaredField("activeSplit");
        activeSplitField.setAccessible(true);
        AliyunLogSourceSplit active = (AliyunLogSourceSplit) activeSplitField.get(reader);

        assertNotNull(active);
        assertEquals("latest-cursor", active.getNextCursor());
    }

    @Test
    public void testMarkAsReadOnlyDrainsRemainingRecordsThenFinishesOnNoProgress() throws Exception {
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                if ("cursor-1".equals(cursor)) {
                    return new PullLogsResult(Collections.emptyList(), shard, cursor, "cursor-end", cursor, 128, 1, 0L);
                }
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        AliyunLogSplitReader reader = new AliyunLogSplitReader(
                fakeClient, "test-project", null, new Properties(), null);

        AliyunLogSourceSplit rwSplit = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-1", null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(rwSplit)));

        // Shard transitions to read-only at runtime (no endCursor fetched by enumerator)
        reader.markAsReadOnly(rwSplit.splitId());

        // First fetch still drains the final batch of records and advances to cursor-end
        RecordsWithSplitIds<PullLogsResult> firstBatch = reader.fetch();
        assertTrue(firstBatch.finishedSplits().isEmpty());
        assertEquals("test-store$0", firstBatch.nextSplit());
        PullLogsResult emitted = firstBatch.nextRecordFromSplit();
        assertNotNull(emitted);
        assertEquals("cursor-end", emitted.getNextCursor());

        // Second fetch sees count == 0 && nextCursor == cursor -> immediately finishes without 1s sleep
        long startMs = System.currentTimeMillis();
        RecordsWithSplitIds<PullLogsResult> secondBatch = reader.fetch();
        long elapsedMs = System.currentTimeMillis() - startMs;

        assertTrue(secondBatch.finishedSplits().contains("test-store$0"));
        assertNull(secondBatch.nextSplit());
        assertTrue("Finished split should exit immediately without sleeping 1s", elapsedMs < 500);

        Field activeSplitField = AliyunLogSplitReader.class.getDeclaredField("activeSplit");
        activeSplitField.setAccessible(true);
        assertNull(activeSplitField.get(reader));
    }

    @Test
    public void testFetchAdvancesInternalCursorWithoutMutatingPassedSplit() throws Exception {
        List<String> requestedCursors = new ArrayList<>();
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                requestedCursors.add(cursor);
                String next = "cursor-0".equals(cursor) ? "cursor-1" : "cursor-2";
                return new PullLogsResult(Collections.emptyList(), shard, cursor, next, cursor, 128, 1, 0L);
            }
        };

        AliyunLogSplitReader reader = new AliyunLogSplitReader(
                fakeClient, "test-project", null, new Properties(), null);

        AliyunLogSourceSplit split = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(split)));

        RecordsWithSplitIds<PullLogsResult> first = reader.fetch();
        assertEquals("test-store$0", first.nextSplit());
        assertEquals("cursor-1", first.nextRecordFromSplit().getNextCursor());

        RecordsWithSplitIds<PullLogsResult> second = reader.fetch();
        assertEquals("test-store$0", second.nextSplit());
        assertEquals("cursor-2", second.nextRecordFromSplit().getNextCursor());

        assertEquals(Arrays.asList("cursor-0", "cursor-1"), requestedCursors);
        // The shared AliyunLogSourceSplit passed in must remain unmodified
        assertEquals("cursor-0", split.getNextCursor());
    }

    @Test
    public void testWakeUpInterruptsSleepingEmptyFetchPromptly() throws Exception {
        CountDownLatch pullReturned = new CountDownLatch(1);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                pullReturned.countDown();
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "5000");
        AliyunLogSplitReader reader = new AliyunLogSplitReader(fakeClient, "test-project", null, props, null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(
                new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null))));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            long startMs = System.currentTimeMillis();
            Future<RecordsWithSplitIds<PullLogsResult>> future = executor.submit(reader::fetch);
            assertTrue(pullReturned.await(2, TimeUnit.SECONDS));
            Thread.sleep(50); // Let fetch enter wakeupSignal.poll(5000ms)
            reader.wakeUp();

            RecordsWithSplitIds<PullLogsResult> result = future.get(2, TimeUnit.SECONDS);
            long elapsedMs = System.currentTimeMillis() - startMs;
            assertNull(result.nextSplit());
            assertTrue("wakeUp() should unblock 5000ms sleep promptly, elapsed=" + elapsedMs, elapsedMs < 1500);
        } finally {
            executor.shutdownNow();
            reader.close();
        }
    }

    @Test
    public void testEarlyWakeUpDuringPullIsNotLostAndMultipleWakeUpsCoalesce() throws Exception {
        CountDownLatch insidePull = new CountDownLatch(1);
        CountDownLatch allowPullReturn = new CountDownLatch(1);
        AtomicInteger callCount = new AtomicInteger(0);

        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                if (callCount.incrementAndGet() == 1) {
                    insidePull.countDown();
                    try {
                        allowPullReturn.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        Properties props = new Properties();
        // Use 300ms backoff so second fetch sleep is fast to assert (>= 200ms)
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "300");
        AliyunLogSplitReader reader = new AliyunLogSplitReader(fakeClient, "test-project", null, props, null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(
                new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null))));

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<RecordsWithSplitIds<PullLogsResult>> firstFuture = executor.submit(reader::fetch);
            assertTrue(insidePull.await(2, TimeUnit.SECONDS));

            // Fire 10 wakeUp() calls BEFORE pullLogs returns -> must not be lost AND must coalesce to 1 signal
            for (int i = 0; i < 10; i++) {
                reader.wakeUp();
            }
            long releaseMs = System.currentTimeMillis();
            allowPullReturn.countDown();
            firstFuture.get(2, TimeUnit.SECONDS);
            long firstElapsed = System.currentTimeMillis() - releaseMs;
            assertTrue("Early wakeUp() should prevent sleeping on first fetch, elapsed=" + firstElapsed,
                    firstElapsed < 200);

            // Second fetch with NO wakeUp() must actually sleep (~1000ms because rawSize <= 1 -> max(1000, 300))
            long secondStart = System.currentTimeMillis();
            reader.fetch();
            long secondElapsed = System.currentTimeMillis() - secondStart;
            assertTrue("Coalesced wakeUps must not skip subsequent normal backoff, elapsed=" + secondElapsed,
                    secondElapsed >= 800);
        } finally {
            executor.shutdownNow();
            reader.close();
        }
    }

    @Test
    public void testWakeUpStormDuringActiveDataFetchCausesZeroDataLoss() throws Exception {
        final int totalBatches = 200;
        AtomicInteger nextSeq = new AtomicInteger(0);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                int seq = nextSeq.getAndIncrement();
                if (seq < totalBatches) {
                    // Interleave empty polls and real batches
                    if (seq % 5 == 0) {
                        return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
                    }
                    String next = "cursor-" + (seq + 1);
                    return new PullLogsResult(Collections.emptyList(), shard, cursor, next, cursor, 256, 1, 0L);
                }
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        AliyunLogSplitReader reader = new AliyunLogSplitReader(fakeClient, "test-project", null, new Properties(), null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(
                new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null))));

        AtomicBoolean stopHammer = new AtomicBoolean(false);
        Thread wakeUpHammer = new Thread(() -> {
            while (!stopHammer.get()) {
                reader.wakeUp();
                Thread.yield();
            }
        });
        wakeUpHammer.start();

        List<String> receivedCursors = new ArrayList<>();
        try {
            for (int i = 0; i < totalBatches; i++) {
                RecordsWithSplitIds<PullLogsResult> batch = reader.fetch();
                String splitId = batch.nextSplit();
                if (splitId != null) {
                    PullLogsResult rec = batch.nextRecordFromSplit();
                    assertNotNull(rec);
                    receivedCursors.add(rec.getNextCursor());
                }
            }
        } finally {
            stopHammer.set(true);
            wakeUpHammer.join(2000);
            reader.close();
        }

        // Expect all non-empty batches (totalBatches - totalBatches/5 = 160) in exact order with zero loss/duplicates
        int expectedNonEmpty = totalBatches - (totalBatches / 5);
        assertEquals(expectedNonEmpty, receivedCursors.size());
        int idx = 0;
        for (int seq = 0; seq < totalBatches; seq++) {
            if (seq % 5 != 0) {
                assertEquals("cursor-" + (seq + 1), receivedCursors.get(idx++));
            }
        }
    }

    @Test
    public void testFetcherManagerCheckpointCommitAndCloseWakeUpSleepingFetcher() throws Exception {
        CountDownLatch pullStarted = new CountDownLatch(1);
        CountDownLatch checkpointCommitted = new CountDownLatch(1);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                pullStarted.countDown();
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }

            @Override
            public void updateCheckpoint(String project, String logstore, String consumerGroup, int shard, boolean readOnly, String checkpoint) {
                checkpointCommitted.countDown();
            }
        };

        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "5000");
        AliyunLogSourceFetcherManager fetcherManager = new AliyunLogSourceFetcherManager(
                () -> new AliyunLogSplitReader(fakeClient, "test-project", "test-cg", props, null),
                new Configuration());

        AliyunLogSourceSplit split = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null);
        fetcherManager.addSplits(Collections.singletonList(split));

        assertTrue(pullStarted.await(3, TimeUnit.SECONDS));
        Thread.sleep(100); // Fetcher is now sleeping in 5000ms backoff

        // Enqueuing a checkpoint commit must trigger wakeUp() and execute promptly (< 1500ms, not 5000ms)
        long commitStart = System.currentTimeMillis();
        AtomicBoolean callbackSuccess = new AtomicBoolean(false);
        CountDownLatch callbackDone = new CountDownLatch(1);
        fetcherManager.commitCheckpoints(Collections.singletonMap(split, "cursor-1"), res -> {
            callbackSuccess.set(res.success);
            callbackDone.countDown();
        });

        assertTrue("Checkpoint commit should wake sleeping fetcher promptly",
                checkpointCommitted.await(2, TimeUnit.SECONDS));
        assertTrue(callbackDone.await(2, TimeUnit.SECONDS));
        assertTrue(callbackSuccess.get());
        long commitElapsed = System.currentTimeMillis() - commitStart;
        assertTrue("Expected commit latency < 1500ms, got " + commitElapsed, commitElapsed < 1500);

        // Wait briefly so fetcher re-enters 5000ms sleep, then close must also return promptly
        Thread.sleep(100);
        long closeStart = System.currentTimeMillis();
        fetcherManager.close(2000);
        long closeElapsed = System.currentTimeMillis() - closeStart;
        assertTrue("Expected close latency < 1500ms, got " + closeElapsed, closeElapsed < 1500);
    }

    @Test
    public void testInterruptedFetchSetsInterruptFlagAndStopsRunning() throws Exception {
        CountDownLatch pullReturned = new CountDownLatch(1);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                pullReturned.countDown();
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS, "5000");
        AliyunLogSplitReader reader = new AliyunLogSplitReader(fakeClient, "test-project", null, props, null);
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(
                new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null))));

        AtomicBoolean interruptPreserved = new AtomicBoolean(false);
        Thread worker = new Thread(() -> {
            try {
                reader.fetch();
                interruptPreserved.set(Thread.currentThread().isInterrupted());
            } catch (Exception ignored) {
            }
        });
        worker.start();

        assertTrue(pullReturned.await(2, TimeUnit.SECONDS));
        Thread.sleep(50);
        worker.interrupt();
        worker.join(2000);

        assertFalse(worker.isAlive());
        assertTrue("InterruptedException should preserve thread interrupt flag", interruptPreserved.get());

        Field runningField = AliyunLogSplitReader.class.getDeclaredField("running");
        runningField.setAccessible(true);
        assertFalse((Boolean) runningField.get(reader));
    }

    @Test
    public void testSplitAlreadyAtStopCursorFinishesImmediatelyWithoutPullLogs() throws Exception {
        AtomicInteger pullCount = new AtomicInteger(0);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public PullLogsResult pullLogs(String project, String logstore, int shard, String cursor, String stopCursor, int count) {
                pullCount.incrementAndGet();
                return new PullLogsResult(Collections.emptyList(), shard, cursor, cursor, cursor, 0, 0, 0L);
            }
        };

        AliyunLogSplitReader reader = new AliyunLogSplitReader(fakeClient, "test-project", null, new Properties(), null);
        AliyunLogSourceSplit emptyRangeSplit = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "same-cursor", "same-cursor");
        reader.handleSplitsChanges(new SplitsAddition<>(Collections.singletonList(emptyRangeSplit)));

        RecordsWithSplitIds<PullLogsResult> batch = reader.fetch();
        assertTrue(batch.finishedSplits().contains("test-store$0"));
        assertNull(batch.nextSplit());
        assertEquals(0, pullCount.get());
    }
}
