package com.aliyun.openservices.log.flink.source.event;

import org.apache.flink.api.connector.source.SourceEvent;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Source event sent from {@code AliyunLogSourceEnumerator} to {@code AliyunLogSourceReader}
 * when one or more previously read-write shards transition to read-only (e.g., after SplitShard or MergeShard).
 */
public class ShardReadOnlyEvent implements SourceEvent {
    private static final long serialVersionUID = 1L;

    private final Set<String> readOnlySplitIds;

    public ShardReadOnlyEvent(String splitId) {
        Set<String> set = new HashSet<>(1);
        set.add(splitId);
        this.readOnlySplitIds = set;
    }

    public ShardReadOnlyEvent(Collection<String> readOnlySplitIds) {
        this.readOnlySplitIds = readOnlySplitIds == null
                ? new HashSet<>()
                : new HashSet<>(readOnlySplitIds);
    }

    public Set<String> getReadOnlySplitIds() {
        return Collections.unmodifiableSet(readOnlySplitIds);
    }

    @Override
    public String toString() {
        return "ShardReadOnlyEvent{readOnlySplitIds=" + readOnlySplitIds + '}';
    }
}
