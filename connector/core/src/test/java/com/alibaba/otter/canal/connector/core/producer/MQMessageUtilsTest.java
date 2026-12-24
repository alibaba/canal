package com.alibaba.otter.canal.connector.core.producer;

import java.util.List;

import org.junit.Assert;
import org.junit.Test;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import com.alibaba.otter.canal.connector.core.producer.MQMessageUtils.EntryRowData;
import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.FlatMessage;

public class MQMessageUtilsTest {

    @Test
    public void testServerIdIsTakenFromEachEntry() {
        EntryRowData[] entries = { insert(4294967295L), insert(0L), insert(null) };
        List<FlatMessage> messages = MQMessageUtils.messageConverter(entries, 1L);

        Assert.assertEquals(Long.valueOf(4294967295L), serverId(messages.get(0)));
        Assert.assertEquals(Long.valueOf(0L), serverId(messages.get(1)));
        Assert.assertNull(serverId(messages.get(2)));
    }

    @Test
    public void testServerIdSurvivesRowPartitioning() {
        FlatMessage message = MQMessageUtils.messageConverter(new EntryRowData[] { insert(42L) }, 1L).get(0);
        FlatMessage[] partitions = MQMessageUtils.messagePartition(message, 2, "shop.orders:id", false);

        for (FlatMessage partition : partitions) {
            Assert.assertEquals(1, partition.getData().size());
            Assert.assertEquals(Long.valueOf(42L), serverId(partition));
        }
    }

    private Long serverId(FlatMessage message) {
        byte[] json = JSON.toJSONBytes(message, JSONWriter.Feature.WriteNulls, JSONWriter.Feature.LargeObject);
        return JSON.parseObject(json).getLong("serverId");
    }

    private EntryRowData insert(Long serverId) {
        CanalEntry.Header.Builder header = CanalEntry.Header.newBuilder().setSchemaName("shop").setTableName("orders");
        if (serverId != null) {
            header.setServerId(serverId);
        }
        EntryRowData data = new EntryRowData();
        data.entry = CanalEntry.Entry.newBuilder().setHeader(header).build();
        CanalEntry.RowChange.Builder change = CanalEntry.RowChange.newBuilder().setEventType(CanalEntry.EventType.INSERT);
        for (String id : new String[] { "1", "2" }) {
            change.addRowDatas(CanalEntry.RowData.newBuilder()
                .addAfterColumns(CanalEntry.Column.newBuilder().setName("id").setValue(id)));
        }
        data.rowChange = change.build();
        return data;
    }
}
