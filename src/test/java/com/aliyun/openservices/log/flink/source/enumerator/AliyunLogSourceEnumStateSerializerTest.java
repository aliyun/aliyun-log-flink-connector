package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class AliyunLogSourceEnumStateSerializerTest {

    @Test
    public void testV2RoundTripWithAssignedAndPendingSplits() throws Exception {
        AliyunLogSourceEnumStateSerializer serializer = new AliyunLogSourceEnumStateSerializer();
        assertEquals(2, serializer.getVersion());

        LogstoreShardMeta meta0 = new LogstoreShardMeta("test-store", 0, "readonly");
        meta0.setEndCursor("end-0");
        AliyunLogSourceSplit split0 = new AliyunLogSourceSplit(meta0, "cur-0", null);
        AliyunLogSourceSplit split1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 1, "readwrite"), "cur-1", "stop-1");
        AliyunLogSourceSplit split2 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("test-store", 2, "readwrite"), "cur-2", null);

        Map<Integer, Set<AliyunLogSourceSplit>> assigned = new HashMap<>();
        assigned.put(0, new HashSet<>(Arrays.asList(split0, split1)));
        assigned.put(1, new HashSet<>());
        Map<String, AliyunLogSourceSplit> pending = new HashMap<>();
        pending.put(split2.splitId(), split2);

        AliyunLogSourceEnumState original = new AliyunLogSourceEnumState(assigned, pending);
        byte[] bytes = serializer.serialize(original);
        AliyunLogSourceEnumState restored = serializer.deserialize(serializer.getVersion(), bytes);

        assertEquals(2, restored.getAssignedSplits().size());
        assertEquals(2, restored.getAssignedSplits().get(0).size());
        assertTrue(restored.getAssignedSplits().get(1).isEmpty());

        Map<String, AliyunLogSourceSplit> reader0ById = new HashMap<>();
        for (AliyunLogSourceSplit s : restored.getAssignedSplits().get(0)) {
            reader0ById.put(s.splitId(), s);
        }
        assertTrue(reader0ById.get("test-store$0").isReadOnly());
        assertEquals("end-0", reader0ById.get("test-store$0").getShardMeta().getEndCursor());
        assertEquals("cur-0", reader0ById.get("test-store$0").getNextCursor());
        assertEquals("stop-1", reader0ById.get("test-store$1").getStopCursor());

        assertEquals(1, restored.getPendingSplits().size());
        AliyunLogSourceSplit restoredPending = restored.getPendingSplits().get("test-store$2");
        assertNotNull(restoredPending);
        assertEquals("cur-2", restoredPending.getNextCursor());
    }

    @Test
    public void testV2RoundTripEmptyState() throws Exception {
        AliyunLogSourceEnumStateSerializer serializer = new AliyunLogSourceEnumStateSerializer();
        AliyunLogSourceEnumState empty = new AliyunLogSourceEnumState();

        byte[] bytes = serializer.serialize(empty);
        AliyunLogSourceEnumState restored = serializer.deserialize(serializer.getVersion(), bytes);

        assertTrue(restored.getAssignedSplits().isEmpty());
        assertTrue(restored.getPendingSplits().isEmpty());
    }

    @Test
    public void testV1JavaSerializationBackwardsCompatibility() throws Exception {
        AliyunLogSourceSplit split0 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("legacy-store", 0, "readwrite"), "legacy-cur-0", null);
        AliyunLogSourceSplit split1 = new AliyunLogSourceSplit(
                new LogstoreShardMeta("legacy-store", 1, "readwrite"), "legacy-cur-1", null);

        Map<Integer, Set<AliyunLogSourceSplit>> assigned = new HashMap<>();
        assigned.put(0, new HashSet<>(Collections.singletonList(split0)));
        Map<String, AliyunLogSourceSplit> pending = new HashMap<>();
        pending.put(split1.splitId(), split1);

        AliyunLogSourceEnumState legacyState = new AliyunLogSourceEnumState(assigned, pending);
        byte[] v1Bytes;
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(legacyState);
            v1Bytes = baos.toByteArray();
        }

        AliyunLogSourceEnumStateSerializer serializer = new AliyunLogSourceEnumStateSerializer();
        AliyunLogSourceEnumState restored = serializer.deserialize(1, v1Bytes);

        assertEquals(1, restored.getAssignedSplits().size());
        AliyunLogSourceSplit restored0 = restored.getAssignedSplits().get(0).iterator().next();
        assertEquals("legacy-store$0", restored0.splitId());
        assertEquals("legacy-cur-0", restored0.getNextCursor());

        assertEquals(1, restored.getPendingSplits().size());
        AliyunLogSourceSplit restored1 = restored.getPendingSplits().get("legacy-store$1");
        assertNotNull(restored1);
        assertEquals("legacy-cur-1", restored1.getNextCursor());

        byte[] v2Bytes = serializer.serialize(legacyState);
        assertTrue("Expected v2 bytes (" + v2Bytes.length + ") < v1 bytes (" + v1Bytes.length + ")",
                v2Bytes.length < v1Bytes.length);
    }

    @Test(expected = IOException.class)
    public void testUnsupportedVersionThrowsIOException() throws Exception {
        new AliyunLogSourceEnumStateSerializer().deserialize(99, new byte[0]);
    }

    @Test(expected = IOException.class)
    public void testCorruptOversizedGroupCountThrowsIOExceptionWithoutOOM() throws Exception {
        byte[] corrupt = new byte[]{
                0x00, 0x00, 0x00, 0x02, // splitVersion = 2
                0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF // assignedGroupCount = Integer.MAX_VALUE
        };
        new AliyunLogSourceEnumStateSerializer().deserialize(2, corrupt);
    }
}
