package com.aliyun.openservices.log.flink.source.reader;

import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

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
}
