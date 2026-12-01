package com.taobao.tddl.dbsync.binlog.event;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

import org.junit.Assert;
import org.junit.Test;

import com.taobao.tddl.dbsync.binlog.LogBuffer;
import com.taobao.tddl.dbsync.binlog.LogEvent;

public class QueryLogEventTest {

    private static final String DATABASE = "test_db";
    private static final String QUERY = "CREATE TABLE `测试` (id int)";
    private static final long SQL_MODE = 0x0102030405060708L;

    @Test
    public void testStandardStatusVariables() throws IOException {
        QueryLogEvent event = assertStatusVariablesDecoded(new byte[0]);
        Assert.assertEquals(-1L, event.getDrcConnectionId());
    }

    @Test
    public void testDrcConnectionId() throws IOException {
        for (long connectionId : new long[] { 0L, 0x12345678L, 0x80000000L, 0xffffffffL }) {
            byte[] statusVars = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN)
                .put((byte) 251).putInt((int) connectionId).array();
            QueryLogEvent event = assertStatusVariablesDecoded(statusVars);
            Assert.assertEquals(connectionId, event.getDrcConnectionId());
        }
    }

    @Test
    public void testIndexAndTableFormatStatusVariables() throws IOException {
        for (int code : new int[] { 247, 249, 250, 252, 253, 255 }) {
            for (int enabled = 0; enabled <= 1; enabled++) {
                assertStatusVariablesDecoded(new byte[] { (byte) code, (byte) enabled });
            }
        }
    }

    @Test
    public void testTableFormatAccAlgorithms() throws IOException {
        for (int algorithm = 0; algorithm <= 3; algorithm++) {
            assertStatusVariablesDecoded(new byte[] { (byte) 248, (byte) algorithm });
        }
    }

    @Test
    public void testCombinedPrivateStatusVariables() throws IOException {
        QueryLogEvent event = assertStatusVariablesDecoded(new byte[] {
            (byte) 255, 1, (byte) 254, 3, 'o', 'l', 'd', (byte) 253, 1,
            (byte) 252, 1, (byte) 251, 0x78, 0x56, 0x34, 0x12,
            (byte) 250, 1, (byte) 249, 1, (byte) 248, 3, (byte) 247, 0
        });
        Assert.assertEquals(0x12345678L, event.getDrcConnectionId());
    }

    @Test
    public void testPrivateStatusVariablesInAscendingOrder() throws IOException {
        QueryLogEvent event = assertStatusVariablesDecoded(new byte[] {
            (byte) 247, 1, (byte) 248, 2, (byte) 249, 0, (byte) 250, 1,
            (byte) 251, 0x78, 0x56, 0x34, 0x12, (byte) 252, 0
        });
        Assert.assertEquals(0x12345678L, event.getDrcConnectionId());
    }

    @Test
    public void testTruncatedOneByteStatusVariables() throws IOException {
        int[] codes = { 247, 248, 249 };
        String[] names = { "Q_OPT_INDEX_FORMAT_SPC_UNBIND", "Q_OPT_TABLE_FORMAT_ACC_ALGORITHM",
            "Q_OPT_TABLE_FORMAT_ACC_ENABLED" };
        for (int i = 0; i < codes.length; i++) {
            try {
                parseEvent(new byte[] { (byte) codes[i] });
                Assert.fail("Expected truncated " + names[i] + " to be rejected");
            } catch (IOException e) {
                Assert.assertTrue(e.getMessage().contains(names[i]));
            }
        }
    }

    @Test
    public void testTruncatedDrcConnectionId() throws IOException {
        try {
            parseEvent(new byte[] { (byte) 251, 1, 2, 3 });
            Assert.fail("Expected truncated DRC connection ID to be rejected");
        } catch (IOException e) {
            Assert.assertTrue(e.getMessage().contains("Q_DRC_CONNECTION_ID"));
        }
    }

    private QueryLogEvent assertStatusVariablesDecoded(byte[] privateStatusVars) throws IOException {
        ByteBuffer statusVars = ByteBuffer.allocate(privateStatusVars.length + 16).order(ByteOrder.LITTLE_ENDIAN);
        statusVars.put(privateStatusVars);
        statusVars.put((byte) QueryLogEvent.Q_CHARSET_CODE).putShort((short) 45)
            .putShort((short) 45).putShort((short) 45);
        statusVars.put((byte) QueryLogEvent.Q_SQL_MODE_CODE).putLong(SQL_MODE);

        QueryLogEvent event = parseEvent(statusVars.array());
        Assert.assertEquals(DATABASE, event.getDbName());
        Assert.assertEquals(QUERY, event.getQuery());
        Assert.assertEquals(45, event.getClientCharset());
        Assert.assertEquals(45, event.getClientCollation());
        Assert.assertEquals(45, event.getServerCollation());
        Assert.assertEquals(SQL_MODE, event.getSqlMode());
        Assert.assertEquals(123L, event.getSessionId());
        return event;
    }

    private QueryLogEvent parseEvent(byte[] statusVars) throws IOException {
        byte[] database = DATABASE.getBytes(StandardCharsets.UTF_8);
        byte[] query = QUERY.getBytes(StandardCharsets.UTF_8);
        int eventLength = FormatDescriptionLogEvent.LOG_EVENT_HEADER_LEN + LogEvent.QUERY_HEADER_LEN
                          + statusVars.length + database.length + 1 + query.length;
        ByteBuffer data = ByteBuffer.allocate(eventLength).order(ByteOrder.LITTLE_ENDIAN);
        data.putInt(0).put((byte) LogEvent.QUERY_EVENT).putInt(1).putInt(eventLength).putInt(eventLength)
            .putShort((short) 0);
        data.putInt(123).putInt(0).put((byte) database.length).putShort((short) 0)
            .putShort((short) statusVars.length);
        data.put(statusVars).put(database).put((byte) 0).put(query);

        LogBuffer buffer = new LogBuffer(data.array(), 0, eventLength);
        FormatDescriptionLogEvent description = new FormatDescriptionLogEvent(4);
        LogHeader header = new LogHeader(buffer, description);
        return new QueryLogEvent(header, buffer, description);
    }
}
