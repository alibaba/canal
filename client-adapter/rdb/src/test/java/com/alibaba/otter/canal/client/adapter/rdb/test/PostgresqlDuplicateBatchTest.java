package com.alibaba.otter.canal.client.adapter.rdb.test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import com.alibaba.druid.pool.DruidDataSource;
import com.alibaba.otter.canal.client.adapter.rdb.config.MappingConfig;
import com.alibaba.otter.canal.client.adapter.rdb.service.RdbSyncService;
import com.alibaba.otter.canal.client.adapter.support.Dml;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class PostgresqlDuplicateBatchTest {

    private DruidDataSource dataSource;
    private String table;

    @Before
    public void setUp() throws SQLException {
        String url = System.getProperty("canal.test.postgresql.url");
        Assume.assumeNotNull(url);

        table = "canal_duplicate_" + UUID.randomUUID().toString().replace("-", "");
        dataSource = new DruidDataSource();
        dataSource.setUrl(url);
        dataSource.setUsername(System.getProperty("canal.test.postgresql.user", "postgres"));
        dataSource.setPassword(System.getProperty("canal.test.postgresql.password", ""));
        dataSource.setDbType("postgresql");
        dataSource.setTestWhileIdle(false);
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE public." + table + " (id integer PRIMARY KEY CHECK (id > 0))");
            statement.execute("INSERT INTO public." + table + " VALUES (1)");
        }
    }

    @After
    public void tearDown() throws SQLException {
        if (dataSource != null) {
            try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS public." + table);
            } finally {
                dataSource.close();
            }
        }
    }

    @Test
    public void duplicatesAtEndAndInMiddleDoNotRollBackOtherRows() throws SQLException {
        sync(true, 2, 1);
        assertEquals(Arrays.asList(1, 2), selectIds());

        sync(true, 3, 1, 4);
        assertEquals(Arrays.asList(1, 2, 3, 4), selectIds());
    }

    @Test
    public void duplicateInOnePartitionPreservesRowsInBothPartitions() throws SQLException {
        syncWithThreads(2, true, 2, 3, 1, 5);
        assertEquals(Arrays.asList(1, 2, 3, 5), selectIds());
    }

    @Test
    public void unrelatedInsertErrorStillRollsBackBatch() throws SQLException {
        assertBatchFails("23514", true, 2, -1);
    }

    @Test
    public void duplicateStillRollsBackBatchWhenSkippingIsDisabled() throws SQLException {
        assertBatchFails("23505", false, 2, 1);
    }

    private void assertBatchFails(String sqlState, boolean skipDuplicates, int... ids) throws SQLException {
        try {
            sync(skipDuplicates, ids);
            fail("Expected the batch to fail with " + sqlState);
        } catch (RuntimeException error) {
            Throwable cause = error;
            while (cause != null && !(cause instanceof SQLException)) {
                cause = cause.getCause();
            }
            assertEquals(sqlState, cause == null ? null : ((SQLException) cause).getSQLState());
        }
        assertEquals(Collections.singletonList(1), selectIds());
    }

    private void sync(boolean skipDuplicates, int... ids) {
        syncWithThreads(1, skipDuplicates, ids);
    }

    private void syncWithThreads(int threads, boolean skipDuplicates, int... ids) {
        MappingConfig config = new MappingConfig();
        config.setDestination("test");
        config.setConcurrent(threads > 1);
        MappingConfig.DbMapping mapping = new MappingConfig.DbMapping();
        mapping.setDatabase("source");
        mapping.setTable("items");
        mapping.setTargetDb("public");
        mapping.setTargetTable(table);
        mapping.setTargetPk(Collections.singletonMap("id", "id"));
        mapping.setMapAll(true);
        config.setDbMapping(mapping);

        Dml batch = new Dml();
        batch.setDestination("test");
        batch.setDatabase("source");
        batch.setTable("items");
        batch.setIsDdl(false);
        batch.setType("INSERT");
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int id : ids) {
            rows.add(Collections.<String, Object>singletonMap("id", id));
        }
        batch.setData(rows);

        RdbSyncService service = new RdbSyncService(dataSource, threads, skipDuplicates);
        try {
            service.sync(Collections.singletonMap("test_source-items", Collections.singletonMap("test", config)),
                Collections.singletonList(batch), null);
        } finally {
            service.close();
        }
    }

    private List<Integer> selectIds() throws SQLException {
        List<Integer> ids = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet results = statement.executeQuery("SELECT id FROM public." + table + " ORDER BY id")) {
            while (results.next()) {
                ids.add(results.getInt(1));
            }
        }
        return ids;
    }
}
