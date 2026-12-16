package com.aliyun.openservices.log.flink.source.reader;

import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.model.MemoryLimiter;
import com.aliyun.openservices.log.flink.model.PullLogsResult;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.RetryPolicy;
import com.aliyun.openservices.log.http.client.ClientConfiguration;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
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
}
