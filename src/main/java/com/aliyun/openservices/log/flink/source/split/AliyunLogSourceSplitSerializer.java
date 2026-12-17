package com.aliyun.openservices.log.flink.source.split;

import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.nio.charset.StandardCharsets;

/**
 * Versioned serializer for {@link AliyunLogSourceSplit}.
 *
 * <p>Version 1 used Java serialization; version 2 uses an explicit compact binary format while
 * retaining full deserialization compatibility with version 1 checkpoints/savepoints.
 */
public class AliyunLogSourceSplitSerializer implements SimpleVersionedSerializer<AliyunLogSourceSplit> {
    static final int VERSION_1 = 1;
    private static final int CURRENT_VERSION = 2;

    @Override
    public int getVersion() {
        return CURRENT_VERSION;
    }

    @Override
    public byte[] serialize(AliyunLogSourceSplit split) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            LogstoreShardMeta shardMeta = split.getShardMeta();
            writeNullableString(out, shardMeta.getLogstore());
            out.writeInt(shardMeta.getShardId());
            writeNullableString(out, shardMeta.getShardStatus());
            writeNullableString(out, shardMeta.getEndCursor());
            writeNullableString(out, split.getNextCursor());
            writeNullableString(out, split.getStopCursor());
            out.writeBoolean(split.isReadOnly());
            out.flush();
            return baos.toByteArray();
        }
    }

    @Override
    public AliyunLogSourceSplit deserialize(int version, byte[] serialized) throws IOException {
        switch (version) {
            case VERSION_1:
                return deserializeV1(serialized);
            case CURRENT_VERSION:
                return deserializeV2(serialized);
            default:
                throw new IOException("Unsupported AliyunLogSourceSplit serializer version: " + version);
        }
    }

    private AliyunLogSourceSplit deserializeV1(byte[] serialized) throws IOException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            return (AliyunLogSourceSplit) ois.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException("Failed to deserialize v1 split", e);
        }
    }

    private AliyunLogSourceSplit deserializeV2(byte[] serialized) throws IOException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
             DataInputStream in = new DataInputStream(bais)) {
            String logstore = readNullableString(in);
            int shardId = in.readInt();
            String shardStatus = readNullableString(in);
            String endCursor = readNullableString(in);
            String nextCursor = readNullableString(in);
            String stopCursor = readNullableString(in);
            boolean isReadOnly = in.readBoolean();

            LogstoreShardMeta shardMeta = new LogstoreShardMeta(logstore, shardId, shardStatus);
            shardMeta.setEndCursor(endCursor);
            AliyunLogSourceSplit split = new AliyunLogSourceSplit(shardMeta, nextCursor, stopCursor);
            split.setReadOnly(isReadOnly);
            return split;
        }
    }

    public static void writeNullableString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
        } else {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
    }

    public static String readNullableString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == -1) {
            return null;
        }
        if (length < 0 || length > in.available()) {
            throw new IOException("Corrupt serialized string length: " + length
                    + " (available bytes: " + in.available() + ")");
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
