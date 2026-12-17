package com.aliyun.openservices.log.flink.source.split;

import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AliyunLogSourceSplitSerializerTest {

    @Test
    public void testV2RoundTripWithAllFields() throws Exception {
        AliyunLogSourceSplitSerializer serializer = new AliyunLogSourceSplitSerializer();
        assertEquals(2, serializer.getVersion());

        LogstoreShardMeta meta = new LogstoreShardMeta("my-logstore", 7, "readonly");
        meta.setEndCursor("end-cursor-7");
        AliyunLogSourceSplit original = new AliyunLogSourceSplit(meta, "next-cursor-7", "stop-cursor-7");

        byte[] bytes = serializer.serialize(original);
        AliyunLogSourceSplit restored = serializer.deserialize(serializer.getVersion(), bytes);

        assertEquals("my-logstore$7", restored.splitId());
        assertEquals("my-logstore", restored.getLogstore());
        assertEquals(7, restored.getShardId());
        assertEquals("readonly", restored.getShardMeta().getShardStatus());
        assertEquals("end-cursor-7", restored.getShardMeta().getEndCursor());
        assertEquals("next-cursor-7", restored.getNextCursor());
        assertEquals("stop-cursor-7", restored.getStopCursor());
        assertTrue(restored.isReadOnly());
    }

    @Test
    public void testV2RoundTripWithNullableFields() throws Exception {
        AliyunLogSourceSplitSerializer serializer = new AliyunLogSourceSplitSerializer();

        LogstoreShardMeta meta = new LogstoreShardMeta("store-nulls", 0, "readwrite");
        AliyunLogSourceSplit original = new AliyunLogSourceSplit(meta, null, null);

        byte[] bytes = serializer.serialize(original);
        AliyunLogSourceSplit restored = serializer.deserialize(serializer.getVersion(), bytes);

        assertEquals("store-nulls$0", restored.splitId());
        assertEquals("readwrite", restored.getShardMeta().getShardStatus());
        assertNull(restored.getShardMeta().getEndCursor());
        assertNull(restored.getNextCursor());
        assertNull(restored.getStopCursor());
        assertFalse(restored.isReadOnly());
    }

    @Test
    public void testV1JavaSerializationBackwardsCompatibility() throws Exception {
        LogstoreShardMeta meta = new LogstoreShardMeta("legacy-store", 3, "readwrite");
        AliyunLogSourceSplit legacySplit = new AliyunLogSourceSplit(meta, "legacy-cursor-3", "legacy-stop-3");

        byte[] v1Bytes;
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(legacySplit);
            v1Bytes = baos.toByteArray();
        }

        AliyunLogSourceSplitSerializer serializer = new AliyunLogSourceSplitSerializer();
        AliyunLogSourceSplit restored = serializer.deserialize(1, v1Bytes);

        assertEquals("legacy-store$3", restored.splitId());
        assertEquals("legacy-store", restored.getLogstore());
        assertEquals(3, restored.getShardId());
        assertEquals("readwrite", restored.getShardMeta().getShardStatus());
        assertEquals("legacy-cursor-3", restored.getNextCursor());
        assertEquals("legacy-stop-3", restored.getStopCursor());
        assertFalse(restored.isReadOnly());

        // Verify v2 binary format is significantly smaller than v1 Java serialization
        byte[] v2Bytes = serializer.serialize(legacySplit);
        assertTrue("Expected v2 bytes (" + v2Bytes.length + ") < v1 bytes (" + v1Bytes.length + ")",
                v2Bytes.length < v1Bytes.length);
    }

    @Test(expected = IOException.class)
    public void testUnsupportedVersionThrowsIOException() throws Exception {
        new AliyunLogSourceSplitSerializer().deserialize(99, new byte[0]);
    }

    @Test(expected = IOException.class)
    public void testCorruptNegativeStringLengthThrowsIOException() throws Exception {
        byte[] corrupt = new byte[]{(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFE}; // -2
        new AliyunLogSourceSplitSerializer().deserialize(2, corrupt);
    }

    @Test(expected = IOException.class)
    public void testCorruptOversizedStringLengthThrowsIOExceptionWithoutOOM() throws Exception {
        byte[] corrupt = new byte[]{0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF}; // Integer.MAX_VALUE
        new AliyunLogSourceSplitSerializer().deserialize(2, corrupt);
    }
}
