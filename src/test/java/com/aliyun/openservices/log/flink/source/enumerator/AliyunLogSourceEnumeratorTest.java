package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.common.Shard;
import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.model.MemoryLimiter;
import com.aliyun.openservices.log.flink.source.AliyunLogSource;
import com.aliyun.openservices.log.flink.source.deserialization.AliyunLogDeserializationSchema;
import com.aliyun.openservices.log.flink.source.enumerator.assigner.ModuloSplitAssigner;
import com.aliyun.openservices.log.flink.source.enumerator.assigner.RoundRobinSplitAssigner;
import com.aliyun.openservices.log.flink.source.event.ShardReadOnlyEvent;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.LogUtil;
import com.aliyun.openservices.log.flink.util.RetryPolicy;
import com.aliyun.openservices.log.http.client.ClientConfiguration;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.util.Collector;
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

    @Test
    public void testStopTimeValidationAndSourceBoundedness() {
        long nowSec = System.currentTimeMillis() / 1000L;
        int historicalStopTime = (int) (nowSec - 3600);
        int futureStopTime = (int) (nowSec + 3600);

        assertEquals(Integer.valueOf(historicalStopTime),
                LogUtil.parseAndValidateStopTime(String.valueOf(historicalStopTime), nowSec));
        assertEquals(null, LogUtil.parseAndValidateStopTime("", nowSec));

        // Unbounded source when stop.time is not set
        AliyunLogSource<String> unbounded = AliyunLogSource.<String>builder()
                .setProject("test-project")
                .setLogStore("test-store")
                .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                .setCredentials("ak", "sk")
                .setDeserializer(new NoOpDeserializer())
                .build();
        assertEquals(Boundedness.CONTINUOUS_UNBOUNDED, unbounded.getBoundedness());

        // Bounded source when historical stop.time is set
        AliyunLogSource<String> bounded = AliyunLogSource.<String>builder()
                .setProject("test-project")
                .setLogStore("test-store")
                .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                .setCredentials("ak", "sk")
                .setDeserializer(new NoOpDeserializer())
                .setStopTime(historicalStopTime)
                .build();
        assertEquals(Boundedness.BOUNDED, bounded.getBoundedness());

        // Future stop.time must be rejected
        try {
            AliyunLogSource.<String>builder()
                    .setProject("test-project")
                    .setLogStore("test-store")
                    .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                    .setCredentials("ak", "sk")
                    .setDeserializer(new NoOpDeserializer())
                    .setStopTime(futureStopTime)
                    .build();
            org.junit.Assert.fail("Expected IllegalArgumentException for future stop.time");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("historical"));
        }

        // StartingPosition.LATEST cannot be combined with bounded stop.time
        try {
            AliyunLogSource.<String>builder()
                    .setProject("test-project")
                    .setLogStore("test-store")
                    .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                    .setCredentials("ak", "sk")
                    .setStartingPosition(com.aliyun.openservices.log.flink.source.StartingPosition.LATEST)
                    .setStopTime(historicalStopTime)
                    .setDeserializer(new NoOpDeserializer())
                    .build();
            org.junit.Assert.fail("Expected IllegalArgumentException for LATEST + stop.time");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("LATEST"));
        }

        // StartingPosition.CHECKPOINT cannot be combined with bounded stop.time
        try {
            AliyunLogSource.<String>builder()
                    .setProject("test-project")
                    .setLogStore("test-store")
                    .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                    .setCredentials("ak", "sk")
                    .setConsumerGroup("test-cg")
                    .setStartingPosition(com.aliyun.openservices.log.flink.source.StartingPosition.CHECKPOINT)
                    .setStopTime(historicalStopTime)
                    .setDeserializer(new NoOpDeserializer())
                    .build();
            org.junit.Assert.fail("Expected IllegalArgumentException for CHECKPOINT + stop.time");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("CHECKPOINT"));
        }

        // Starting timestamp > stop.time must fail fast at build() time
        try {
            AliyunLogSource.<String>builder()
                    .setProject("test-project")
                    .setLogStore("test-store")
                    .setEndpoint("cn-hangzhou.log.aliyuncs.com")
                    .setCredentials("ak", "sk")
                    .setStartingPosition(String.valueOf(historicalStopTime + 60))
                    .setStopTime(historicalStopTime)
                    .setDeserializer(new NoOpDeserializer())
                    .build();
            org.junit.Assert.fail("Expected IllegalArgumentException for start > stop.time");
        } catch (IllegalArgumentException expected) {
            assertTrue(expected.getMessage().contains("stop.time"));
        }
    }

    @Test(expected = IllegalArgumentException.class)
    public void testEnumeratorRejectsStartTimestampAfterStopTime() {
        long nowSec = System.currentTimeMillis() / 1000L;
        Properties props = baseProps();
        props.setProperty(ConfigConstants.LOG_CONSUMER_BEGIN_POSITION, String.valueOf(nowSec - 100));
        props.setProperty(ConfigConstants.STOP_TIME, String.valueOf(nowSec - 200));

        new AliyunLogSourceEnumerator(
                new RecordingEnumeratorContext(1), "test-project", "test-store", "ak", "sk",
                props, new ModuloSplitAssigner(), null);
    }

    @Test
    public void testBoundedModeSignalsNoMoreSplitsAndHandlesFailover() {
        long nowSec = System.currentTimeMillis() / 1000L;
        int stopTimeSec = (int) (nowSec - 600);
        Properties props = baseProps();
        props.setProperty(ConfigConstants.STOP_TIME, String.valueOf(stopTimeSec));

        // Parallelism 3 with only 2 shards -> reader 2 gets 0 splits and still receives NoMoreSplits
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(3);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                props, new ModuloSplitAssigner(), null);

        LogClientProxy fakeClient = new LogClientProxy(
                "cn-hangzhou.log.aliyuncs.com", "ak", "sk", "test",
                RetryPolicy.builder().build(), new MemoryLimiter(new Properties()), new ClientConfiguration()) {
            @Override
            public List<Shard> listShards(String project, String logstore) {
                return Arrays.asList(
                        new Shard(0, "readwrite", "00", "7f", 0),
                        new Shard(1, "readwrite", "80", "ff", 0));
            }

            @Override
            public String getBeginCursor(String project, String logstore, int shard) {
                return "begin-" + shard;
            }

            @Override
            public String getCursorAtTimestamp(String project, String logstore, int shard, int timestamp) {
                assertEquals(stopTimeSec, timestamp);
                return "stop-" + shard;
            }
        };
        enumerator.setLogClientForTesting(fakeClient);

        // Initial discovery runs before readers register
        enumerator.discoverAndAssignSplits();
        assertTrue(context.assignedSplits.isEmpty());
        assertTrue(context.noMoreSplitsSubtasks.isEmpty());
        assertEquals(0, context.periodicDiscoveryCount);

        // Register all 3 readers -> each receives its splits + exactly one NoMoreSplits signal
        context.registerReader(0);
        enumerator.addReader(0);
        context.registerReader(1);
        enumerator.addReader(1);
        context.registerReader(2);
        enumerator.addReader(2);

        assertEquals(2, context.assignedSplits.size());
        for (AliyunLogSourceSplit split : context.assignedSplits) {
            assertEquals("stop-" + split.getShardId(), split.getStopCursor());
        }
        assertEquals(Arrays.asList(0, 1, 2), context.noMoreSplitsSubtasks);

        // Extra handleSplitRequest must not duplicate NoMoreSplits
        enumerator.handleSplitRequest(0, "localhost");
        assertEquals(3, context.noMoreSplitsSubtasks.size());

        // Simulate reader 0 failover: Flink unregisters failed reader 0, returns split 0, then reader 0 restarts
        context.unregisterReader(0);
        AliyunLogSourceSplit returned0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "mid-0", "stop-0");
        context.assignedSplits.clear();
        context.assignedSplitIds.clear();
        enumerator.addSplitsBack(Collections.singletonList(returned0), 0);
        // Reader 1 and 2 were already signaled NoMoreSplits, so split 0 waits for reader 0 to restart
        assertTrue(context.assignedSplits.isEmpty());

        context.registerReader(0);
        enumerator.addReader(0);
        assertEquals(1, context.assignedSplits.size());
        assertEquals("test-store$0", context.assignedSplits.get(0).splitId());
        assertEquals("mid-0", context.assignedSplits.get(0).getNextCursor());
        // Reader 0 receives a fresh NoMoreSplits signal after restart
        assertEquals(Arrays.asList(0, 1, 2, 0), context.noMoreSplitsSubtasks);
    }

    @Test
    public void testBoundedRescaleLocalFailoverModuloDoesNotDropSplit() {
        long nowSec = System.currentTimeMillis() / 1000L;
        Properties props = baseProps();
        props.setProperty(ConfigConstants.STOP_TIME, String.valueOf(nowSec - 600));

        // Restored from p=2 checkpoint with 4 shards, now rescaled to p=3
        AliyunLogSourceSplit s0 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "c0", "stop0");
        AliyunLogSourceSplit s1 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 1, "readwrite"), "c1", "stop1");
        AliyunLogSourceSplit s2 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 2, "readwrite"), "c2", "stop2");
        AliyunLogSourceSplit s3 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 3, "readwrite"), "c3", "stop3");

        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        assignedMap.put(0, new HashSet<>(Arrays.asList(s0, s2)));
        assignedMap.put(1, new HashSet<>(Arrays.asList(s1, s3)));

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, Collections.emptyMap());
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(3);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                props, new ModuloSplitAssigner(), restoredState);

        for (int r = 0; r < 3; r++) {
            context.registerReader(r);
            enumerator.addReader(r);
        }
        assertEquals(Arrays.asList(0, 1, 2), context.noMoreSplitsSubtasks);

        // Local failover of reader 1 which received s2 (2 % 3 == 2 != 1) from Flink operator state
        context.unregisterReader(1);
        AliyunLogSourceSplit returnedS2 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 2, "readwrite"), "c2-latest", "stop2");
        enumerator.addSplitsBack(Collections.singletonList(returnedS2), 1);
        assertTrue("Healthy readers already signaled NoMoreSplits must not get new splits",
                context.assignedSplits.isEmpty());

        // Reader 1 restarts -> must directly receive returned s2 before NoMoreSplits
        context.registerReader(1);
        enumerator.addReader(1);

        assertEquals(1, context.assignedSplits.size());
        assertEquals("test-store$2", context.assignedSplits.get(0).splitId());
        assertEquals("c2-latest", context.assignedSplits.get(0).getNextCursor());
        assertEquals(Arrays.asList(0, 1, 2, 1), context.noMoreSplitsSubtasks);
    }

    @Test
    public void testBoundedRescaleLocalFailoverRoundRobinDoesNotDropSplit() {
        long nowSec = System.currentTimeMillis() / 1000L;
        Properties props = baseProps();
        props.setProperty(ConfigConstants.STOP_TIME, String.valueOf(nowSec - 600));

        // Restored from p=1 checkpoint {0: {s0, s1}}, now rescaled to p=2 with RoundRobinSplitAssigner
        AliyunLogSourceSplit s0 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 0, "readwrite"), "c0", "stop0");
        AliyunLogSourceSplit s1 = new AliyunLogSourceSplit(new LogstoreShardMeta("test-store", 1, "readwrite"), "c1", "stop1");

        Map<Integer, Set<AliyunLogSourceSplit>> assignedMap = new HashMap<>();
        assignedMap.put(0, new HashSet<>(Arrays.asList(s0, s1)));

        AliyunLogSourceEnumState restoredState = new AliyunLogSourceEnumState(assignedMap, Collections.emptyMap());
        RecordingEnumeratorContext context = new RecordingEnumeratorContext(2);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                props, new RoundRobinSplitAssigner(), restoredState);

        context.registerReader(0);
        enumerator.addReader(0);
        context.registerReader(1);
        enumerator.addReader(1);
        assertEquals(Arrays.asList(0, 1), context.noMoreSplitsSubtasks);

        // Reader 0 fails locally and returns s0 (while s1 still sits in old assignedSplits.get(0))
        context.unregisterReader(0);
        AliyunLogSourceSplit returnedS0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 0, "readwrite"), "c0-latest", "stop0");
        enumerator.addSplitsBack(Collections.singletonList(returnedS0), 0);
        assertTrue(context.assignedSplits.isEmpty());

        // Reader 0 restarts -> must directly receive returned s0 before NoMoreSplits
        context.registerReader(0);
        enumerator.addReader(0);

        assertEquals(1, context.assignedSplits.size());
        assertEquals("test-store$0", context.assignedSplits.get(0).splitId());
        assertEquals("c0-latest", context.assignedSplits.get(0).getNextCursor());
        assertEquals(Arrays.asList(0, 1, 0), context.noMoreSplitsSubtasks);
    }

    @Test
    public void testRestoreWithOnlyEmptyAssignedSetsDoesNotSkipDiscovery() {
        long nowSec = System.currentTimeMillis() / 1000L;
        Properties props = baseProps();
        props.setProperty(ConfigConstants.STOP_TIME, String.valueOf(nowSec - 600));

        // Checkpoint taken when reader 0 was registered ({0: []}) before any splits were discovered
        Map<Integer, Set<AliyunLogSourceSplit>> emptyAssigned = new HashMap<>();
        emptyAssigned.put(0, new HashSet<>());
        AliyunLogSourceEnumState emptyState = new AliyunLogSourceEnumState(emptyAssigned, Collections.emptyMap());

        RecordingEnumeratorContext context = new RecordingEnumeratorContext(1);
        AliyunLogSourceEnumerator enumerator = new AliyunLogSourceEnumerator(
                context, "test-project", "test-store", "ak", "sk",
                props, new ModuloSplitAssigner(), emptyState);

        context.registerReader(0);
        enumerator.addReader(0);
        // Must NOT prematurely signal NoMoreSplits because initial discovery has not discovered any splits yet
        assertTrue("Empty assigned sets must not trigger NoMoreSplits before discovery",
                context.noMoreSplitsSubtasks.isEmpty());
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
        final List<Integer> noMoreSplitsSubtasks = new ArrayList<>();
        int periodicDiscoveryCount = 0;

        RecordingEnumeratorContext(int parallelism) {
            this.parallelism = parallelism;
        }

        void registerReader(int subtaskId) {
            readers.put(subtaskId, new ReaderInfo(subtaskId, "localhost"));
        }

        void unregisterReader(int subtaskId) {
            readers.remove(subtaskId);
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
            noMoreSplitsSubtasks.add(subtask);
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler, long initialDelay, long period) {
            periodicDiscoveryCount++;
        }

        @Override
        public void runInCoordinatorThread(Runnable runnable) {
            runnable.run();
        }
    }

    private static final class NoOpDeserializer implements AliyunLogDeserializationSchema<String> {
        @Override
        public void deserialize(com.aliyun.openservices.log.flink.model.PullLogsResult record, Collector<String> out) {
        }

        @Override
        public TypeInformation<String> getProducedType() {
            return Types.STRING;
        }
    }
}
