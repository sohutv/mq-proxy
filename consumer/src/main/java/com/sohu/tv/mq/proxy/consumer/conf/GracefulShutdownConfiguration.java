package com.sohu.tv.mq.proxy.consumer.conf;

import com.sohu.tv.mq.proxy.consumer.rocketmq.TopicWatchManager;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import redis.clients.jedis.JedisCluster;

@Configuration
public class GracefulShutdownConfiguration {

    @Autowired(required = false)
    private JedisCluster jedisCluster;

    @Autowired
    private TopicWatchManager topicWatchManager;

    @PreDestroy
    public void shutdown() {
        topicWatchManager.shutdown();
        jedisCluster.close();
    }
}
