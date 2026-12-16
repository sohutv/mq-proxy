package com.sohu.tv.mq.proxy.consumer.rocketmq;

import com.sohu.tv.mq.proxy.consumer.Application;
import com.sohu.tv.mq.proxy.consumer.model.ConsumerQueueOffset;
import com.sohu.tv.mq.proxy.consumer.model.FetchRequest;
import com.sohu.tv.mq.proxy.consumer.rocketmq.ConsumerManager.ConsumerProxy;
import com.sohu.tv.mq.proxy.store.IRedis;
import com.sohu.tv.mq.util.CommonUtil;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.junit4.SpringRunner;
import redis.clients.jedis.params.SetParams;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Real integration tests for TopicWatchManager.
 * <p>
 * These tests require the same Redis/RocketMQ environment used by
 * MessageFetcherTest. A unique RocketMQ consumer group is registered for each
 * test and unregistered in finally blocks.
 */
@RunWith(SpringRunner.class)
@SpringBootTest(classes = Application.class)
public class TopicWatchManagerRealTest {

    private static final String TOPIC = "mqcloud-http-test-topic";
    private static final String CONSUMER = "clustering-mqcloud-http-consumer";

    @Autowired
    private TopicWatchManager topicWatchManager;

    @Autowired
    private ConsumerManager consumerManager;

    @Autowired
    private IRedis redis;

    @Before
    public void waitForRealPubSubSubscriber() throws Exception {
        String probeTopic = "topic-watch-real-probe-" + UUID.randomUUID();
        CountDownLatch received = new CountDownLatch(1);
        topicWatchManager.getWatchMap().put(probeTopic, received);
        try {
            boolean ok = false;
            for (int i = 0; i < 50 && !ok; i++) {
                topicWatchManager.publish(probeTopic);
                ok = received.await(100, TimeUnit.MILLISECONDS);
            }
            Assert.assertTrue("real Redis Pub/Sub subscriber was not ready", ok);
        } finally {
            topicWatchManager.getWatchMap().remove(probeTopic, received);
        }
    }

    @Test(timeout = 30000)
    public void realRedisLockMgetAndRocketMqWatchReleaseLock() throws Exception {
        String group = CONSUMER;
        ConsumerProxy consumer = consumerManager.getConsumer(group);
        configureWatchTimeout(consumer, 3000L);
        List<ConsumerQueueOffset> offsets = consumer.consumerQueueOffsetManager().getClusteringQueueOffsets();
        Assert.assertFalse("topic has no subscribed queues", offsets.isEmpty());

        FetchRequest request = request(group);
        // Verify the real cluster MGET path independently of watch-task
        // timing by installing one lock per subscribed broker.
        List<String> lockKeys = brokerLockKeys(offsets);
        List<String> ownedKeys = acquireLocks(lockKeys);
        Thread waiter = null;
        try {
            Assert.assertTrue("real MGET did not observe all broker locks",
                    topicWatchManager.hasWatchLock(consumer));
            topicWatchManager.getWatchMap().remove(TOPIC);
            waiter = Thread.ofVirtual().start(() -> topicWatchManager.waitWatch(request, consumer));
            awaitCondition(() -> topicWatchManager.getWatchMap().containsKey(TOPIC),
                    5000, "real waitWatch did not register state");
            Thread activeWaiter = waiter;
            awaitCondition(() -> activeWaiter.getState() == Thread.State.TIMED_WAITING
                            || activeWaiter.getState() == Thread.State.WAITING,
                    5000, "real waitWatch did not enter latch wait");

            releaseOwnedLocks(ownedKeys);
            topicWatchManager.watch(consumer, offsets);
            waiter.join(15000);
            Assert.assertFalse("real watch notification did not wake waiter", waiter.isAlive());
            awaitCondition(topicWatchManager.getWatchLockKeySet()::isEmpty, 5000,
                    "watch did not finish and release its lock");
            for (String key : lockKeys) {
                Assert.assertNull("watch lock remained in Redis: " + key, redis.get(key));
            }
        } finally {
            if (waiter != null && waiter.isAlive()) {
                waiter.interrupt();
            }
            releaseOwnedLocks(lockKeys);
            releaseOwnedLocks(ownedKeys);
        }
    }

    @Test(timeout = 30000)
    public void realExternalPubSubWakesLocalManagerWaiter() throws Exception {
        String group = CONSUMER;
        ConsumerProxy consumer = consumerManager.getConsumer(group);
        Thread waiter = null;
        try {
            List<ConsumerQueueOffset> offsets = consumer.consumerQueueOffsetManager().getClusteringQueueOffsets();
            Assert.assertFalse("topic has no subscribed queues", offsets.isEmpty());

            // Install all broker locks so waitWatch() definitely enters its
            // latch wait. Publishing directly through Redis represents the
            // notification sent by another deployment.
            List<String> lockKeys = brokerLockKeys(offsets);
            List<String> ownedKeys = acquireLocks(lockKeys);
            try {
                FetchRequest request = request(group);
                long startNanos = System.nanoTime();
                waiter = Thread.ofVirtual().start(() -> topicWatchManager.waitWatch(request, consumer));
                awaitCondition(() -> topicWatchManager.getWatchMap().containsKey(TOPIC), 5000,
                        "waitWatch did not register a latch");
                Thread activeWaiter = waiter;
                awaitCondition(() -> activeWaiter.getState() == Thread.State.TIMED_WAITING
                                || activeWaiter.getState() == Thread.State.WAITING,
                        5000, "waitWatch did not enter latch wait");
                Assert.assertTrue("waiter returned before external notification", waiter.isAlive());

                topicWatchManager.publish(TOPIC);

                waiter.join(900);
                Assert.assertFalse("waiter was not woken by external Pub/Sub notification",
                        waiter.isAlive());
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                Assert.assertTrue("waiter appears to have returned only by its 1s timeout: " + elapsedMillis,
                        elapsedMillis < 950);
                Assert.assertTrue(topicWatchManager.getWatchMap().containsKey(TOPIC));
            } finally {
                releaseOwnedLocks(ownedKeys);
            }
        } finally {
            if (waiter != null && waiter.isAlive()) {
                waiter.interrupt();
            }
        }
    }

    @Test(timeout = 30000)
    public void realOtherMachineLockIsNotDeleted() throws Exception {
        String key = topicWatchManager.buildWatchLockKey(
                TOPIC, "real-lock-broker-" + UUID.randomUUID());
        Assert.assertEquals("OK", redis.set(key, "real-other-machine", redisSetParams()));
        try {
            topicWatchManager.releaseWatchLockKey(key);
            Assert.assertEquals("real-other-machine", redis.get(key));
        } finally {
            redis.del(key);
        }
    }

    @Test(timeout = 30000)
    public void realRocketMqWatchFailureStillPublishesAndReleasesLock() throws Exception {
        String group = CONSUMER;
        ConsumerProxy consumer = consumerManager.getConsumer(group);
        String fakeBroker = "real-invalid-broker-" + UUID.randomUUID();
        String key = topicWatchManager.buildWatchLockKey(TOPIC, fakeBroker);
        try {
            Assert.assertEquals("OK", redis.set(key, CommonUtil.IP, redisSetParams()));
            topicWatchManager.getWatchMap().remove(TOPIC);

            // RocketMQ cannot resolve this broker, exercising startWatch's
            // Throwable path and its finally cleanup/notification behavior.
            TopicWatchManager.WatchTask watchTask = new TopicWatchManager.WatchTask(
                    fakeBroker, key);
            topicWatchManager.startWatch(watchTask, consumer);

            Assert.assertTrue("failed watch did not publish notification",
                    topicWatchManager.getWatchMap().containsKey(TOPIC));
            Assert.assertNull("failed watch left a Redis lock", redis.get(key));
        } finally {
            redis.del(key);
        }
    }

    @Test(timeout = 30000)
    public void realLmqWatchTimeoutReleasesLockAndWakesWaiter() throws Exception {
        ConsumerProxy consumer = configuredLmqConsumer();
        String topic = consumer.getTopic();
        List<ConsumerQueueOffset> offsets = consumer.consumerQueueOffsetManager().getClusteringQueueOffsets();
        Assume.assumeTrue("configured LMQ consumer has no assigned queue", !offsets.isEmpty());

        for (ConsumerQueueOffset offset : offsets) {
            Assert.assertEquals("LMQ must use its logical queue", 0,
                    offset.getMessageQueue().getQueueId());
        }
        List<String> lockKeys = brokerLockKeys(topic, offsets);
        List<String> ownedKeys = acquireLocks(lockKeys);
        Thread waiter = null;
        try {
            FetchRequest request = request(consumer.getGroup(), topic);
            topicWatchManager.getWatchMap().remove(topic);
            waiter = Thread.ofVirtual().start(() -> topicWatchManager.waitWatch(request, consumer));
            awaitCondition(() -> topicWatchManager.getWatchMap().containsKey(topic), 5000,
                    "LMQ waitWatch did not register a latch");
            Thread activeWaiter = waiter;
            awaitCondition(() -> activeWaiter.getState() == Thread.State.TIMED_WAITING
                            || activeWaiter.getState() == Thread.State.WAITING,
                    5000, "LMQ waitWatch did not enter latch wait");

            releaseOwnedLocks(ownedKeys);
//            configureWatchTimeout(consumer, 1000L);
            topicWatchManager.watch(consumer, offsets);

            waiter.join(consumer.getConsumerTimeoutMillisWhenSuspend());
            Assert.assertFalse("LMQ watch notification did not wake waiter", waiter.isAlive());
            awaitCondition(topicWatchManager.getWatchLockKeySet()::isEmpty, consumer.getConsumerTimeoutMillisWhenSuspend(),
                    "LMQ watch did not release its lock");
            for (String key : lockKeys) {
                Assert.assertNull("LMQ watch lock remained in Redis: " + key, redis.get(key));
            }
        } finally {
            if (waiter != null && waiter.isAlive()) {
                waiter.interrupt();
            }
            releaseOwnedLocks(lockKeys);
            releaseOwnedLocks(ownedKeys);
        }
    }

    @Test(timeout = 30000)
    public void realLmqWatchCanBeConfiguredWithoutChangingNormalTopicTests() throws Exception {
        ConsumerProxy consumer = configuredLmqConsumer();
        Assert.assertTrue(consumer.getTopic().startsWith("%LMQ%"));
        for (ConsumerQueueOffset offset : consumer.consumerQueueOffsetManager().getClusteringQueueOffsets()) {
            Assert.assertEquals(0, offset.getMessageQueue().getQueueId());
        }
    }

    private List<String> brokerLockKeys(List<ConsumerQueueOffset> offsets) {
        return brokerLockKeys(TOPIC, offsets);
    }

    private List<String> brokerLockKeys(String topic, List<ConsumerQueueOffset> offsets) {
        Set<String> brokers = new java.util.HashSet<>();
        for (ConsumerQueueOffset offset : offsets) {
            brokers.add(offset.getMessageQueue().getBrokerName());
        }
        List<String> keys = new ArrayList<>();
        for (String broker : brokers) {
            keys.add(topicWatchManager.buildWatchLockKey(topic, broker));
        }
        return keys;
    }

    private FetchRequest request(String group) {
        return request(group, TOPIC);
    }

    private FetchRequest request(String group, String topic) {
        FetchRequest request = new FetchRequest();
        request.setTopic(topic);
        request.setConsumer(group);
        return request;
    }

    private ConsumerProxy configuredLmqConsumer() throws Exception {
        String parent = "lmq-test-topic";
        String lmqName = "watch-test";
        String group = "consumer" + UUID.randomUUID();
        FetchRequest request = request(group, parent);
        request.setLiteTopic(lmqName);
        ConsumerProxy consumer = consumerManager.getConsumer(request);
        Assume.assumeTrue("configured consumer is not an LMQ consumer",
                consumer != null && consumer.getTopic() != null
                        && consumer.getTopic().startsWith("%LMQ%"));
        return consumer;
    }

    private void configureWatchTimeout(ConsumerProxy consumer, long timeoutMillis) {
        consumer.consumer().getConsumer().setConsumerTimeoutMillisWhenSuspend(timeoutMillis);
    }

    private SetParams redisSetParams() {
        return SetParams.setParams().nx().px(30000);
    }

    private List<String> acquireLocks(List<String> lockKeys) {
        List<String> ownedKeys = new ArrayList<>();
        try {
            Map<String, String> lockValues = new LinkedHashMap<>();
            for (String key : lockKeys) {
                Assert.assertNull("test lock already exists; refusing to touch another owner: " + key,
                        redis.get(key));
                lockValues.put(key, CommonUtil.IP);
            }
            Map<String, Object> results = redis.mset(lockValues, redisSetParams());
            Assert.assertNotNull("real Redis mset returned null", results);
            Assert.assertEquals("real Redis mset returned an incomplete result", lockValues.size(), results.size());
            for (String key : lockKeys) {
                if ("OK".equals(results.get(key))) {
                    ownedKeys.add(key);
                }
                Assert.assertEquals("failed to acquire test lock with mset: " + key,
                        "OK", results.get(key));
            }
            return ownedKeys;
        } catch (AssertionError | RuntimeException failure) {
            releaseOwnedLocks(ownedKeys);
            throw failure;
        }
    }

    private void releaseOwnedLocks(List<String> keys) {
        for (String key : keys) {
            try {
                if (CommonUtil.IP.equals(redis.get(key))) {
                    redis.del(key);
                }
            } catch (Throwable ignored) {
                // Do not mask the original integration-test failure.
            }
        }
    }

    private void awaitCondition(BooleanSupplier condition, long timeoutMillis, String message)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        Assert.assertTrue(message, condition.getAsBoolean());
    }
}
