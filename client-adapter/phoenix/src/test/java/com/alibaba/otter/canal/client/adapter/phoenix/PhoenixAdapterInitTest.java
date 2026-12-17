package com.alibaba.otter.canal.client.adapter.phoenix;

import com.alibaba.otter.canal.client.adapter.support.OuterAdapterConfig;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;

public class PhoenixAdapterInitTest {

    @Test
    public void failsWhenDriverCannotBeLoaded() {
        String driverClass = "com.example.missing.PhoenixDriver";
        OuterAdapterConfig configuration = new OuterAdapterConfig();
        configuration.setKey("test");
        configuration.setProperties(Collections.singletonMap("jdbc.driverClassName", driverClass));

        try {
            new PhoenixAdapter().init(configuration, null);
            Assert.fail("Expected initialization to fail when the JDBC driver cannot be loaded");
        } catch (IllegalStateException e) {
            Assert.assertTrue(e.getMessage().contains(driverClass));
            Assert.assertTrue(e.getCause() instanceof ClassNotFoundException);
        }
    }

    @Test
    public void rejectsMissingOrBlankDriverClassName() {
        assertMissingDriverClassNameRejected(new OuterAdapterConfig());

        OuterAdapterConfig missingProperty = new OuterAdapterConfig();
        missingProperty.setProperties(Collections.<String, String>emptyMap());
        assertMissingDriverClassNameRejected(missingProperty);

        OuterAdapterConfig blankProperty = new OuterAdapterConfig();
        blankProperty.setProperties(Collections.singletonMap("jdbc.driverClassName", " "));
        assertMissingDriverClassNameRejected(blankProperty);
    }

    private static void assertMissingDriverClassNameRejected(OuterAdapterConfig configuration) {
        try {
            new PhoenixAdapter().init(configuration, null);
            Assert.fail("Expected initialization to reject a missing or blank JDBC driver class name");
        } catch (IllegalArgumentException e) {
            Assert.assertTrue(e.getMessage().contains("jdbc.driverClassName"));
        }
    }
}
