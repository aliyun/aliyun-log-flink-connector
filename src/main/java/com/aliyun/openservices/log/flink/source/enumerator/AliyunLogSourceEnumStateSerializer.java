package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplitSerializer;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Versioned serializer for {@link AliyunLogSourceEnumState}.
 *
 * <p>Version 1 used Java serialization; version 2 uses an explicit compact binary format delegating
 * split serialization to {@link AliyunLogSourceSplitSerializer} while retaining full deserialization
 * compatibility with version 1 checkpoints/savepoints.
 */
public class AliyunLogSourceEnumStateSerializer implements SimpleVersionedSerializer<AliyunLogSourceEnumState> {
    static final int VERSION_1 = 1;
    private static final int CURRENT_VERSION = 2;

    private final AliyunLogSourceSplitSerializer splitSerializer = new AliyunLogSourceSplitSerializer();

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(AliyunLogSourceEnumState state) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(splitSerializer.getVersion());

            Map<Integer, Set<AliyunLogSourceSplit>> assignedSplits = state.getAssignedSplits();
            out.writeInt(assignedSplits.size());
            for (Map.Entry<Integer, Set<AliyunLogSourceSplit>> entry : assignedSplits.entrySet()) {
                out.writeInt(entry.getKey());
                Set<AliyunLogSourceSplit> splits = entry.getValue();
                out.writeInt(splits.size());
                for (AliyunLogSourceSplit split : splits) {
                    byte[] splitBytes = splitSerializer.serialize(split);
                    out.writeInt(splitBytes.length);
                    out.write(splitBytes);
                }
            }

            Map<String, AliyunLogSourceSplit> pendingSplits = state.getPendingSplits();
            out.writeInt(pendingSplits.size());
            for (Map.Entry<String, AliyunLogSourceSplit> entry : pendingSplits.entrySet()) {
                AliyunLogSourceSplitSerializer.writeNullableString(out, entry.getKey());
                byte[] splitBytes = splitSerializer.serialize(entry.getValue());
                out.writeInt(splitBytes.length);
                out.write(splitBytes);
            }

            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public AliyunLogSourceEnumState deserialize(int version, byte[] serialized) throws IOException {
        switch (version) {
            case VERSION_1:
                return deserializeV1(serialized);
            case CURRENT_VERSION:
                return deserializeV2(serialized);
            default:
                throw new IOException("Unsupported AliyunLogSourceEnumState serializer version: " + version);
        }
    }

    private AliyunLogSourceEnumState deserializeV1(byte[] serialized) throws IOException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            return (AliyunLogSourceEnumState) ois.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException("Failed to deserialize v1 enumerator state", e);
        }
    }

    private AliyunLogSourceEnumState deserializeV2(byte[] serialized) throws IOException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
             DataInputStream in = new DataInputStream(bais)) {
            int splitVersion = in.readInt();

            int assignedGroupCount = readBoundedCount(in, "assignedGroupCount");
            Map<Integer, Set<AliyunLogSourceSplit>> assignedSplits = new HashMap<>();
            for (int i = 0; i < assignedGroupCount; i++) {
                int readerId = in.readInt();
                int splitCount = readBoundedCount(in, "splitCount");
                Set<AliyunLogSourceSplit> splits = new HashSet<>();
                for (int j = 0; j < splitCount; j++) {
                    byte[] splitBytes = readBytes(in);
                    splits.add(splitSerializer.deserialize(splitVersion, splitBytes));
                }
                assignedSplits.put(readerId, splits);
            }

            int pendingCount = readBoundedCount(in, "pendingCount");
            Map<String, AliyunLogSourceSplit> pendingSplits = new HashMap<>();
            for (int i = 0; i < pendingCount; i++) {
                String splitId = AliyunLogSourceSplitSerializer.readNullableString(in);
                byte[] splitBytes = readBytes(in);
                pendingSplits.put(splitId, splitSerializer.deserialize(splitVersion, splitBytes));
            }

            return new AliyunLogSourceEnumState(assignedSplits, pendingSplits);
        }
    }

    private static int readBoundedCount(DataInputStream in, String fieldName) throws IOException {
        int value = in.readInt();
        if (value < 0 || value > in.available()) {
            throw new IOException("Corrupt serialized " + fieldName + ": " + value
                    + " (available bytes: " + in.available() + ")");
        }
        return value;
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int len = readBoundedCount(in, "splitByteLength");
        byte[] bytes = new byte[len];
        in.readFully(bytes);
        return bytes;
    }
}
