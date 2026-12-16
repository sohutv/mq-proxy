package com.sohu.tv.mq.proxy.store;

import redis.clients.jedis.*;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.params.ZAddParams;
import redis.clients.jedis.util.Pool;

import java.util.*;
import java.util.function.Function;

/**
 * 池化的redis
 *
 * @author: yongfeigao
 * @date: 2022/7/22 14:39
 */
public class PooledRedis implements IRedis {

    private Pool<Jedis> pool;

    public PooledRedis() {
        this.pool = new JedisPool();
    }

    @Override
    public void init(RedisConfiguration redisConfiguration) {
        this.pool = new JedisPool(redisConfiguration.getPoolConfig(),
                redisConfiguration.getHost(),
                redisConfiguration.getPort(),
                redisConfiguration.getConnectionTimeout(),
                redisConfiguration.getSoTimeout(),
                redisConfiguration.getPassword(),
                Protocol.DEFAULT_DATABASE, null);
    }

    @Override
    public Pool<Jedis> getPool() {
        return pool;
    }

    @Override
    public JedisCluster getJedisCluster() {
        return null;
    }

    @Override
    public String get(String key) {
        return execute(jedis -> jedis.get(key));
    }

    @Override
    public String set(String key, String value, SetParams params) {
        return execute(jedis -> jedis.set(key, value, params));
    }

    @Override
    public Map<String, Object> mset(Map<String, String> keyValueMap, SetParams params) {
        if (keyValueMap == null || keyValueMap.isEmpty()) {
            return Collections.EMPTY_MAP;
        }
        Map<String, Object> result = new LinkedHashMap<>(keyValueMap.size());
        try (Jedis jedis = pool.getResource()) {
            Pipeline pipeline = jedis.pipelined();
            Map<String, Response<String>> responses = new LinkedHashMap<>(keyValueMap.size());
            keyValueMap.forEach((key, value) ->
                    responses.put(key, pipeline.set(key, value, params)));
            pipeline.sync();
            responses.forEach((key, response) -> result.put(key, response.get()));
        }
        return result;
    }

    @Override
    public Long del(String key) {
        return execute(jedis -> jedis.del(key));
    }

    @Override
    public Boolean exists(String key) {
        return execute(jedis -> jedis.exists(key));
    }

    @Override
    public Long incrBy(String key, long increment) {
        return execute(jedis -> jedis.incrBy(key, increment));
    }

    @Override
    public Long hset(String key, String field, String value) {
        return execute(jedis -> jedis.hset(key, field, value));
    }

    @Override
    public String hget(String key, String field) {
        return execute(jedis -> jedis.hget(key, field));
    }

    @Override
    public Map<String, String> hgetAll(String key) {
        return execute(jedis -> jedis.hgetAll(key));
    }

    @Override
    public Long hdel(String key, String... field) {
        return execute(jedis -> jedis.hdel(key, field));
    }

    @Override
    public Long hsetnx(String key, String field, String value) {
        return execute(jedis -> jedis.hsetnx(key, field, value));
    }

    @Override
    public Long incr(String key) {
        return execute(jedis -> jedis.incr(key));
    }

    @Override
    public String set(String key, String value) {
        return execute(jedis -> jedis.set(key, value));
    }

    @Override
    public Long zadd(String key, double score, String member) {
        return execute(jedis -> jedis.zadd(key, score, member));
    }

    @Override
    public Long zadd(String key, double score, String member, ZAddParams params) {
        return execute(jedis -> jedis.zadd(key, score, member, params));
    }

    @Override
    public Long zrem(String key, String... members) {
        return execute(jedis -> jedis.zrem(key, members));
    }

    @Override
    public Set<Tuple> zrangeWithScores(String key, long start, long end) {
        return execute(jedis -> jedis.zrangeWithScores(key, start, end));
    }

    @Override
    public List<String> mget(String... keys) {
        return execute(jedis -> jedis.mget(keys));
    }

    @Override
    public Long publish(String channel, String message) {
        return execute(jedis -> jedis.publish(channel, message));
    }

    @Override
    public void subscribe(JedisPubSub jedisPubSub, String... channels) {
        Jedis jedis = pool.getResource();
        try {
            jedis.subscribe(jedisPubSub, channels);
        } finally {
            jedis.close();
        }
    }

    private <R> R execute(Function<Jedis, R> function) {
        try (Jedis jedis = pool.getResource()) {
            return function.apply(jedis);
        }
    }

    public void setPool(Pool<Jedis> pool) {
        this.pool = pool;
    }
}
