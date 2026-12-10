package com.taobao.tddl.dbsync.binlog;

import java.nio.charset.Charset;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.rules.Timeout;

import com.taobao.tddl.dbsync.binlog.JsonConversion.Json_Value;
import com.taobao.tddl.dbsync.binlog.JsonConversion.Json_enum_type;

public class JsonConversion_Json_ValueTest {

    @Rule
    public final ExpectedException thrown        = ExpectedException.none();

    @SuppressWarnings("deprecation")
    @Rule
    public final Timeout           globalTimeout = new Timeout(10000);

    /* testedClasses: JsonConversion_Json_Value */
    // Test written by Diffblue Cover.

    @Test
    public void constructorInputNullNotNullOutputVoid() {

        // Arrange
        final Json_enum_type t = null;
        final String value = ",";

        // Act, creating object to test constructor
        final Json_Value objectUnderTest = new Json_Value(t, value);

        // Assert side effects
        Assert.assertEquals(",", objectUnderTest.m_string_value);
    }

    // Test written by Diffblue Cover.
    @Test
    public void parse_valueInputZeroNotNullPositiveNotNullOutputIllegalArgumentException() {

        // Arrange
        final int type = 0;
        final LogBuffer buffer = new LogBuffer();
        final long len = 4_294_967_297L;
        final String charsetName = "3";

        // Act
        thrown.expect(IllegalArgumentException.class);
        JsonConversion.parse_value(type, buffer, len, charsetName);
        // Method is not expected to return due to exception thrown
    }

    // test for 5127
    @Test
    public void testJsonKeyContainsSpecialCharacter() {

        // {"internal_uri_rewrite": {"(.*)(/[^/]+\\.(mp|MP)4)$": "$1/mp4$2"}}
        String jsonData = "{\"internal_uri_rewrite\": {\"(.*)(/[^/]+\\\\.(mp|MP)4)$\": \"$1/mp4$2\"}}";
        byte[] data = new byte[] { 1, 0, 74, 0, 11, 0, 20, 0, 0, 31, 0, 105, 110, 116, 101, 114, 110, 97, 108, 95, 117,
                                   114, 105, 95, 114, 101, 119, 114, 105, 116, 101, 1, 0, 43, 0, 11, 0, 23, 0, 12, 34,
                                   0, 40, 46, 42, 41, 40, 47, 91, 94, 47, 93, 43, 92, 46, 40, 109, 112, 124, 77, 80, 41,
                                   52, 41, 36, 8, 36, 49, 47, 109, 112, 52, 36, 50 };
        final LogBuffer buffer = new LogBuffer(data, 0, 74);

        Charset charset = Charset.forName("UTF-8");
        Json_Value jsonValue = JsonConversion.parse_value(0, buffer, 74, charset);
        StringBuilder builder = new StringBuilder();
        jsonValue.toJsonString(builder, charset);

        Assert.assertEquals(builder.toString(), jsonData);

        Assert.assertEquals(jsonValue.key(0, charset), "internal_uri_rewrite");

        Json_Value element = jsonValue.element(0, charset);
        Assert.assertEquals(element.key(0, charset), "(.*)(/[^/]+\\.(mp|MP)4)$");
    }

    @Test
    public void testLargeArrayOfNestedArrays() {
        // [["s0"], ["s1"], ...] in the large array format, each element a small array holding one string
        int count = 3000;
        int outerHeader = 8 + 5 * count;
        int innerSize = 4 + 3 + 1 + 6; // header, one value entry, length byte, up to 6 characters
        byte[] data = new byte[outerHeader + innerSize * count];
        putInt(data, 0, count, 4);
        putInt(data, 4, data.length, 4);
        StringBuilder expected = new StringBuilder("[");
        for (int i = 0; i < count; i++) {
            String s = "s" + i;
            int inner = outerHeader + innerSize * i;
            data[8 + 5 * i] = JsonConversion.JSONB_TYPE_SMALL_ARRAY;
            putInt(data, 8 + 5 * i + 1, inner, 4);
            putInt(data, inner, 1, 2);
            putInt(data, inner + 2, innerSize, 2);
            data[inner + 4] = JsonConversion.JSONB_TYPE_STRING;
            putInt(data, inner + 5, 7, 2);
            data[inner + 7] = (byte) s.length();
            System.arraycopy(s.getBytes(), 0, data, inner + 8, s.length());
            expected.append(i > 0 ? ", " : "").append("[\"").append(s).append("\"]");
        }
        expected.append("]");

        Charset charset = Charset.forName("UTF-8");
        LogBuffer buffer = new LogBuffer(data, 0, data.length);
        Json_Value jsonValue = JsonConversion.parse_value(JsonConversion.JSONB_TYPE_LARGE_ARRAY,
            buffer,
            data.length,
            charset);
        StringBuilder builder = new StringBuilder();
        jsonValue.toJsonString(builder, charset);

        Assert.assertEquals(expected.toString(), builder.toString());
    }

    private static void putInt(byte[] data, int offset, int value, int bytes) {
        for (int i = 0; i < bytes; i++) {
            data[offset + i] = (byte) (value >>> (8 * i));
        }
    }

    /**
     * A TIME value inside a JSON document is stored as an opaque value: field type,
     * length and the 8-byte little-endian packed time ((hms << 24) | frac).
     */
    private static String jsonTime(boolean negative, int hour, int minute, int second, int frac) {
        long packed = ((((long) hour << 12) | (minute << 6) | second) << 24) | frac;
        if (negative) {
            packed = -packed;
        }
        byte[] data = new byte[10];
        data[0] = (byte) LogEvent.MYSQL_TYPE_TIME;
        data[1] = 8;
        for (int i = 0; i < 8; i++) {
            data[2 + i] = (byte) (packed >> (8 * i));
        }
        Charset charset = Charset.forName("UTF-8");
        Json_Value jsonValue = JsonConversion.parse_value(JsonConversion.JSONB_TYPE_OPAQUE,
            new LogBuffer(data, 0, data.length),
            data.length,
            charset);
        StringBuilder builder = new StringBuilder();
        jsonValue.toJsonString(builder, charset);
        return builder.toString();
    }

    @Test
    public void testJsonTimeHours() {
        Assert.assertEquals("\"99:59:59.000000\"", jsonTime(false, 99, 59, 59, 0));
        Assert.assertEquals("\"101:00:01.000000\"", jsonTime(false, 101, 0, 1, 0));
        Assert.assertEquals("\"838:59:59.000000\"", jsonTime(false, 838, 59, 59, 0));
        Assert.assertEquals("\"100:00:01.000000\"", jsonTime(false, 100, 0, 1, 0));
        Assert.assertEquals("\"-100:00:01.500000\"", jsonTime(true, 100, 0, 1, 500000));
    }
}
