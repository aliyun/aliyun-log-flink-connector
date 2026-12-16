package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.common.Shard;
import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.model.MemoryLimiter;
import com.aliyun.openservices.log.flink.source.enumerator.assigner.ModuloSplitAssigner;
import com.aliyun.openservices.log.flink.source.event.ShardReadOnlyEvent;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.RetryPolicy;
import com.aliyun.openservices.log.http.client.ClientConfiguration;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AliyunLogSourceEnumeratorTest {

    @Test
    public void testHasConsumerGroupReturnsTrueWhenConfigured() {
        assertTrue(AliyunLogSourceEnumerator.hasConsumerGroup("consumer-group"));
    }

    @Test
    public void testHasConsumerGroupReturnsFalseWhenNotConfigured() {
        assertFalse(AliyunLogSourceEnumerator.hasConsumerGroup(null));
        assertFalse(AliyunLogSourceEnumerator.hasConsumerGroup(""));
    }

    @Test
    public void testRestoreDoesNotReassignAlreadyAssignedSplitsButAssignsPending() {
        AliyunLogSourceSplit assigned0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "stale-cursor-0", null);
        AliyunLogSourceSplit assigned1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "stale-cursor-1", null);
        AliyunLogSourceSplit pending2 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 2, "readwrite"), "fresh-cursor-2", null);

        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        assignedMap.put(0, new HashSet<>(Collections.singletonList(assigned0)));
        assignedMap.put(1, new HashSet<>(Collections.singletonList(assigned1)));
        Map<String, AliyunLogSourceSplit> pendingMap = new HashMap<>();
        pendingMap.put(pending2.splitId(), pending2);

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, pendingMap);
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(2);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                baseProps(), new ModuloSplitAssigner(), restoredState);

        context.registerReader(0);
        enumerator.addReader(0);
        enumerator.handleSplitRequest(0, "localhost");
        context.registerReader(1);
        enumerator.addReader(1);
        enumerator.handleSplitRequest(1, "localhost");

        // Only pending2 (shard 2 -> 2 % 2 == 0) should be assigned; assigned0 & assigned1 must NOT be re-sent
        assertEquals(1, context.assignedSplitIds.size());
        assertEquals(pending2.splitId(), context.assignedSplitIds.get(0));
        assertEquals("fresh-cursor-2", context.assignedSplits.get(0).getNextCursor());
    }

    @Test
    public void testRestoreScaleDownDoesNotReassignOutOfRangeAssignedSplits() {
        AliyunLogSourceSplit assigned0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "stale-cursor-0", null);
        AliyunLogSourceSplit assigned1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "stale-cursor-1", null);

        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        assignedMap.put(0, new HashSet<>(Collections.singletonList(assigned0)));
        assignedMap.put(1, new HashSet<>(Collections.singletonList(assigned1)));

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, Collections.emptyMap());
        // Scale down from parallelism 2 -> 1
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(1);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                baseProps(), new ModuloSplitAssigner(), restoredState);

        context.registerReader(0);
        enumerator.addReader(0);
        enumerator.handleSplitRequest(0, "localhost");

        // Flink Operator ListState already redistributed both splits to reader 0 with latest cursors
        assertTrue("Enumerator must not re-assign stale splits on scale-down",
                context.assignedSplits.isEmpty());
    }

    @Test
    public void testAddSplitsBackReassignsReturnedSplitEvenAfterRescale() {
        AliyunLogSourceSplit oldSplit1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "old-cursor-1", null);
        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        // Originally assigned to reader 1 before scale-down to parallelism 1
        assignedMap.put(1, new HashSet<>(Collections.singletonList(oldSplit1)));

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, Collections.emptyMap());
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(1);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                baseProps(), new ModuloSplitAssigner(), restoredState);

        context.registerReader(0);
        enumerator.addReader(0);
        assertTrue(context.assignedSplits.isEmpty());

        // Reader 0 fails and returns split 1 with updated cursor
        AliyunLogSourceSplit returnedSplit1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "returned-cursor-1", null);
        enumerator.addSplitsBack(Collections.singletonList(returnedSplit1), 0);

        assertEquals(1, context.assignedSplits.size());
        assertEquals(returnedSplit1.splitId(), context.assignedSplits.get(0).splitId());
        assertEquals("returned-cursor-1", context.assignedSplits.get(0).getNextCursor());
    }

    @Test
    public void testDiscoveryNotifiesReadersWhenExistingShardBecomesReadOnlyAndNeverReassigns() throws Exception {
        AliyunLogSourceSplit assigned0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "cursor-0", null);
        AliyunLogSourceSplit assigned1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "cursor-1", null);

        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        assignedMap.put(0, new HashSet<>(Collections.singletonList(assigned0)));
        assignedMap.put(1, new HashSet<>(Collections.singletonList(assigned1)));

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, Collections.emptyMap());
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(2);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                baseProps(), new ModuloSplitAssigner(), restoredState);

        AtomicInteger getEndCursorCalls = new AtomicInteger(0);
        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public List<Shard> listShards(String project, String logstore) {
                return Arrays.asList(
                        new Shard(0, "readonly", "00", "7f", 0),
                        new Shard(1, "readwrite", "80", "ff", 0),
                        new Shard(2, "readwrite", "00", "3f", 0),
                        new Shard(3, "readwrite", "40", "7f", 0));
            }

            @Override
            public String getEndCursor(String project, String logstore, int shard) {
                getEndCursorCalls.incrementAndGet();
                return "end-cursor-" + shard;
            }

            @Override
            public String getBeginCursor(String project, String logstore, int shard) {
                return "begin-cursor-" + shard;
            }
        };
        enumerator.setLogClientForTesting(fakeClient);

        context.registerReader(0);
        enumerator.addReader(0);
        context.registerReader(1);
        enumerator.addReader(1);

        // First discovery: shard 0 transitions RW -> RO without calling getEndCursor, shards 2 & 3 are newly discovered
        enumerator.discoverAndAssignSplits();

        assertEquals(0, getEndCursorCalls.get());
        assertEquals(2, context.assignedSplitIds.size());
        assertTrue(context.assignedSplitIds.contains("test-store$2"));
        assertTrue(context.assignedSplitIds.contains("test-store$3"));
        assertFalse(context.assignedSplitIds.contains("test-store$0"));

        // Both registered readers should have received ShardReadOnlyEvent for shard 0
        assertEquals(2, context.sentEvents.size());
        for (SourceEvent event : context.sentEvents) {
            assertTrue(event instanceof ShardReadOnlyEvent);
            ShardReadOnlyEvent roEvent = (ShardReadOnlyEvent) event;
            assertTrue(roEvent.getReadOnlySplitIds().contains("test-store$0"));
        }

        // Second discovery: shard 0 is already marked RO -> no duplicate event or reassignment
        context.sentEvents.clear();
        context.assignedSplits.clear();
        context.assignedSplitIds.clear();
        enumerator.discoverAndAssignSplits();

        assertEquals(0, getEndCursorCalls.get());
        assertTrue(context.sentEvents.isEmpty());
        assertTrue(context.assignedSplits.isEmpty());

        // Snapshot and restore: shard 0 must stay readonly and never be re-assigned
        AliyunLogSourceEnumState nextSnapshot = enumerator.snapshotState(1L);
        RecordingEnumeratorContext restoredContext = new RecordingEnumeratorContext(2);
        AliyunLogSourceEnumerator restoredEnumerator = new AliyunLogSourceEnumerator(
                restoredContext, "test-project", "test-store", "ak", "sk",
                baseProps(), new ModuloSplitAssigner(), nextSnapshot);
        restoredEnumerator.setLogClientForTesting(fakeClient);

        restoredContext.registerReader(0);
        restoredEnumerator.addReader(0);
        assertTrue(restoredContext.assignedSplits.isEmpty());
        // Reader 0 receives known readonly event on registration (safe no-op if already finished)
        assertEquals(1, restoredContext.sentEvents.size());
        ShardReadOnlyEvent onRestoreEvent = (ShardReadOnlyEvent) restoredContext.sentEvents.get(0);
        assertTrue(onRestoreEvent.getReadOnlySplitIds().contains("test-store$0"));

        // Subsequent discovery on restored enumerator still skips shard 0
        restoredContext.sentEvents.clear();
        restoredEnumerator.discoverAndAssignSplits();
        assertEquals(0, getEndCursorCalls.get());
        assertTrue(restoredContext.assignedSplits.isEmpty());
        assertTrue(restoredContext.sentEvents.isEmpty());
    }

    private static Properties baseProps() {
        Properties props = new Properties();
        props.setProperty(ConfigConstants.LOG_ENDPOINT, "cn-hangzhou.log.aliyuncs.com");
        return props;
    }

    private static class RecordingEnumeratorContext implements SplitEnumeratorContext<AliyunLogSourceSplit> {
        private final int parallelism;
        private final Map<Integer, ReaderInfo> readers = new HashMap<>();
        final List<AliyunLogSourceSplit> assignedSplits = new ArrayList<>();
        final List<String> assignedSplitIds = new ArrayList<>();
        final List<SourceEvent> sentEvents = new ArrayList<>();

        RecordingEnumeratorContext(int parallelism) {
            this.parallelism = parallelism;
        }

        void registerReader(int subtaskId) {
            readers.put(subtaskId, new ReaderInfo(subtaskId, "localhost"));
        }

        @Override
        public SplitEnumeratorMetricGroup metricGroup() {
            return null;
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            sentEvents.add(event);
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Map<Integer, ReaderInfo> registeredReaders() {
            return readers;
        }

        @Override
        public void assignSplits(SplitsAssignment<AliyunLogSourceSplit> newSplitAssignments) {
            for (List<AliyunLogSourceSplit> list : newSplitAssignments.assignment().values()) {
                for (AliyunLogSourceSplit split : list) {
                    assignedSplits.add(split);
                    assignedSplitIds.add(split.splitId());
                }
            }
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler, long initialDelay, long period) {
        }

        @Override
        public void runInCoordinatorThread(Runnable runnable) {
            runnable.run();
        }
    }
}
