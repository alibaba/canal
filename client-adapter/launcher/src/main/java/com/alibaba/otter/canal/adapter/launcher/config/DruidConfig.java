package com.alibaba.otter.canal.adapter.launcher.config;

import java.util.HashMap;
import java.util.Map;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.alibaba.druid.support.http.StatViewServlet;

@Configuration
public class DruidConfig {

    /**
     * Register the Druid stat view servlet only when explicitly enabled.
     * <p>
     * The servlet used to be registered unconditionally, which exposed the Druid monitoring page
     * (e.g. {@code /druid/index.html}) on every adapter instance. Disable it by default and turn it
     * on with {@code canal.adapter.druid.stat-view-servlet.enabled=true}.
     */
    @Bean
    @ConditionalOnProperty(name = "canal.adapter.druid.stat-view-servlet.enabled", havingValue = "true")
    public ServletRegistrationBean<StatViewServlet> statViewServlet(){
        ServletRegistrationBean<StatViewServlet> bean = new ServletRegistrationBean<>( new StatViewServlet(),"/druid/*");
        Map<String,String> initParams = new HashMap<>();
        initParams.put("allow","");
        bean.setInitParameters(initParams);
        return  bean;
    }
}
