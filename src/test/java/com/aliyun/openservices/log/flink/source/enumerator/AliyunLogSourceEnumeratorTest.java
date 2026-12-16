package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.source.enumerator.assigner.ModuloSplitAssigner;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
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
        public void sendEventToSourceReader(int subtaskId, org.apache.flink.api.connector.source.SourceEvent event) {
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
