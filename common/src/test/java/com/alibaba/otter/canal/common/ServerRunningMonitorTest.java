package com.alibaba.otter.canal.common;

import java.lang.reflect.Constructor;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.I0Itec.zkclient.IZkConnection;
import org.I0Itec.zkclient.InMemoryConnection;
import org.apache.zookeeper.CreateMode;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import com.alibaba.otter.canal.common.utils.JsonUtils;
import com.alibaba.otter.canal.common.zookeeper.ZkClientx;
import com.alibaba.otter.canal.common.zookeeper.ZookeeperPathUtils;
import com.alibaba.otter.canal.common.zookeeper.running.ServerRunningData;
import com.alibaba.otter.canal.common.zookeeper.running.ServerRunningListener;
import com.alibaba.otter.canal.common.zookeeper.running.ServerRunningMonitor;

public class ServerRunningMonitorTest {

    private final String               destination   = "test";
    private final String               path          = ZookeeperPathUtils.getDestinationServerRunning(destination);
    private final ServerRunningMonitor monitor       = new ServerRunningMonitor(new ServerRunningData("local"));
    private final AtomicInteger        attempts      = new AtomicInteger();
    private final AtomicInteger        exits         = new AtomicInteger();
    private final CountDownLatch       recovered     = new CountDownLatch(1);
    private final InMemoryConnection   connection    = new InMemoryConnection();
    private int                        failOnAttempt = 1;
    private ZkClientx                  client;

    @Before
    public void setUp() throws Exception {
        Constructor<ZkClientx> constructor = ZkClientx.class.getDeclaredConstructor(IZkConnection.class, int.class);
        constructor.setAccessible(true);
        client = constructor.newInstance(connection, 5000);
        client.createPersistent(ZookeeperPathUtils.getDestinationPath(destination), true);
        monitor.setDestination(destination);
        monitor.setZkClient(client);
        monitor.setDelayTime(0);
        monitor.setListener(new ServerRunningListener() {

            public void processActiveEnter() {
                int attempt = attempts.incrementAndGet();
                if (attempt == failOnAttempt) {
                    throw new CanalException("failed to load instance configuration");
                }
                if (attempt > failOnAttempt) {
                    recovered.countDown();
                }
            }

            public void processActiveExit() {
                exits.incrementAndGet();
            }

            public void processStart() {
            }

            public void processStop() {
            }
        });
    }

    @After
    public void tearDown() throws InterruptedException {
        try {
            if (monitor.isStart()) {
                monitor.stop();
            }
        } finally {
            // 先退出内存连接的事件线程，避免与 ZkClient.close() 的事件锁互相等待
            connection.close();
            if (client != null) {
                client.close();
            }
        }
    }

    @Test
    public void testRetryAfterFailedTakeover() throws Exception {
        client.create(path, JsonUtils.marshalToByte(new ServerRunningData("previous")), CreateMode.EPHEMERAL);
        monitor.start();
        Assert.assertEquals(0, attempts.get());

        assertRecoveryAfterDeletion();
    }

    @Test
    public void testRetryAfterPreviousOwnerFailsToReactivate() throws Exception {
        failOnAttempt = 2;
        monitor.start();
        Assert.assertEquals(1, attempts.get());

        assertRecoveryAfterDeletion();
    }

    private void assertRecoveryAfterDeletion() throws Exception {
        client.delete(path);
        Assert.assertTrue("failed takeover should allow another election", recovered.await(5, TimeUnit.SECONDS));
        Assert.assertEquals(failOnAttempt + 1, attempts.get());
        Assert.assertEquals(1, exits.get());
        Assert.assertTrue(monitor.check());
    }

    @Test
    public void testFailedInitialStartupStopsMonitor() {
        monitor.start();
        Assert.assertFalse(monitor.isStart());
        Assert.assertFalse(client.exists(path));
        Assert.assertEquals(1, attempts.get());
        Assert.assertEquals(1, exits.get());
    }
}
