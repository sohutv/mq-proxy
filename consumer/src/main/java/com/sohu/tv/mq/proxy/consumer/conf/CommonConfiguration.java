package com.sohu.tv.mq.proxy.consumer.conf;

import com.sohu.tv.mq.proxy.store.IRedis;
import com.sohu.tv.mq.proxy.store.PooledRedis;
import com.sohu.tv.mq.proxy.store.RedisConfiguration;
import com.sohu.tv.mq.proxy.util.ServiceLoadUtil;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import org.apache.catalina.connector.Connector;
import org.apache.coyote.AbstractProtocol;
import org.apache.coyote.ProtocolHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.OkHttp3ClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;
import redis.clients.jedis.JedisCluster;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 通用配置
 *
 * @author: yongfeigao
 * @date: 2022/6/1 10:17
 */
@Configuration
public class CommonConfiguration {

    @Value("${mqcloud.domain}")
    private String mqcloudDomain;

    @Bean
    @ConfigurationProperties("redis")
    public RedisConfiguration redisConfiguration() {
        return new RedisConfiguration();
    }

    @Bean
    public IRedis redis(RedisConfiguration redisConfiguration) {
        IRedis redis = ServiceLoadUtil.loadService(IRedis.class, PooledRedis.class);
        redis.init(redisConfiguration);
        return redis;
    }

    @Bean
    public JedisCluster jedisCluster(IRedis redis) {
        return redis.getJedisCluster();
    }

    @Bean
    public RestTemplate mqCloudRestTemplate(RestTemplateBuilder restTemplateBuilder) {
        RestTemplate restTemplate =
                restTemplateBuilder.requestFactory(() -> new OkHttp3ClientHttpRequestFactory(new OkHttpClient.Builder()
                        .connectionPool(new ConnectionPool())
                        .connectTimeout(2000, TimeUnit.MILLISECONDS)
                        .readTimeout(1000, TimeUnit.MILLISECONDS)
                        .writeTimeout(1000, TimeUnit.MILLISECONDS).build()))
                        .rootUri("http://" + mqcloudDomain).build();
        return restTemplate;
    }

    /**
     * 配置tomcat使用虚拟线程
     */
    @Bean
    public TomcatServletWebServerFactory tomcatFactory() {
        TomcatServletWebServerFactory factory = new TomcatServletWebServerFactory();
        factory.addConnectorCustomizers((Connector connector) -> {
            int port = connector.getPort();
            if (port <= 0) {
                return;
            }
            ProtocolHandler handler = connector.getProtocolHandler();
            if (handler instanceof AbstractProtocol<?> protocol) {
                protocol.setExecutor(Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("tomcat-vt-", 0).factory()));
            }
        });
        return factory;
    }
}
