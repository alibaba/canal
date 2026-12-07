package com.taobao.tddl.dbsync.binlog.event;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.BitSet;

import org.junit.Assert;
import org.junit.Test;

import com.taobao.tddl.dbsync.binlog.LogBuffer;
import com.taobao.tddl.dbsync.binlog.LogEvent;

public class RowsLogBufferTimeTest {

    /**
     * Old MYSQL_TYPE_TIME (before MySQL 5.6.4) is stored as a 3-byte little-endian
     * signed integer HHMMSS.
     */
    private static Serializable decodeOldTime(int hhmmss) {
        byte[] data = new byte[4];
        data[0] = 0; // null bitmap: the only column is not null
        data[1] = (byte) hhmmss;
        data[2] = (byte) (hhmmss >> 8);
        data[3] = (byte) (hhmmss >> 16);
        RowsLogBuffer rows = new RowsLogBuffer(new LogBuffer(data, 0, data.length),
            1,
            StandardCharsets.UTF_8,
            0,
            false);
        BitSet columns = new BitSet(1);
        columns.set(0);
        Assert.assertTrue(rows.nextOneRow(columns));
        return rows.nextValue("t", 0, LogEvent.MYSQL_TYPE_TIME, 0);
    }

    @Test
    public void testOldTimeHours() {
        Assert.assertEquals("99:59:59", decodeOldTime(995959));
        Assert.assertEquals("101:00:01", decodeOldTime(1010001));
        Assert.assertEquals("838:59:59", decodeOldTime(8385959));
        Assert.assertEquals("100:00:01", decodeOldTime(1000001));
        Assert.assertEquals("-100:00:01", decodeOldTime(-1000001));
    }
}
