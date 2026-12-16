package com.sohu.tv.mq.proxy.consumer.rocketmq;

import com.sohu.tv.mq.proxy.consumer.model.ConsumerQueueOffset;
import com.sohu.tv.mq.proxy.consumer.model.FetchRequest;
import com.sohu.tv.mq.proxy.consumer.rocketmq.ConsumerManager.ConsumerProxy;
import com.sohu.tv.mq.proxy.store.IRedis;
import com.sohu.tv.mq.util.CommonUtil;
import io.micrometer.core.instrument.Metrics;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchResponseHeader;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.params.SetParams;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

import static com.sohu.tv.mq.proxy.consumer.offset.ConsumerQueueOffsetManager.SPLITER;

@Slf4j
@Component
public class TopicWatchManager {
    public static final String WATCH_LOCK = "wl";
    public static final long WATCH_LOCK_TTL_EXTRA_MILLIS = 5000L;

    public static final String WATCH_NOTIFY_CHANNEL = "watch";

    @Autowired
    private ConsumerManager consumerManager;

    @Autowired
    private IRedis redis;

    private ConcurrentMap<String, CountDownLatch> watchMap = new ConcurrentHashMap<>();

    private ConcurrentSkipListSet<String> watchLockKeySet = new ConcurrentSkipListSet<>();

    private JedisPubSub jedisPubSub;

    /**
     * Watch task launcher. The default keeps the production virtual-thread
     * behavior; tests can replace it with a synchronous launcher so the
     * watch() path is deterministic without sleeping or polling.
     */
    private BiConsumer<String, Runnable> watchTaskStarter =
            (threadName, task) -> Thread.ofVirtual().name(threadName, 0).start(task);

    private volatile boolean shutdown = false;

    public boolean noNeedWatch(FetchRequest request, ConsumerProxy consumer) {
        return request.isTimeConsume() || !consumer.isWatchEnabled();
    }

    /**
     * 等待watch
     */
    public void waitWatch(FetchRequest request, ConsumerProxy consumer) {
        if (shutdown) {
            return;
        }
        String topic = consumer.getTopic();
        CountDownLatch latch = watchMap.computeIfAbsent(topic, key -> new CountDownLatch(1));
        if (!hasWatchLock(consumer)) {
            return;
        }
        // 如果watchMap中topic对应的latch不是当前的latch，说明watch已经被唤醒过了，不需要再等待
        if (watchMap.get(topic) != latch) {
            return;
        }
        long start = System.currentTimeMillis();
        String latchResult = "ok";
        try {
            if (!latch.await(request.getWatchWaitTime(), TimeUnit.MILLISECONDS)) {
                latchResult = "timeout";
            }
        } catch (Exception e) {
            latchResult = "error";
            log.error("wait watch error, topic:{} consumerName:{}", topic, request.getConsumer(), e);
        }
        String consumerName = consumer.isLmqConsumer() ? consumer.getParentTopic() : request.getConsumer();
        Metrics.timer("custom_watch_wait_cost", "consumer", consumerName, "result", latchResult)
                .record(System.currentTimeMillis() - start, TimeUnit.MILLISECONDS);
    }

    /**
     * 检查是否有watch锁，所有broker都有锁才算有锁
     */
    public boolean hasWatchLock(ConsumerProxy consumer) {
        Set<String> brokerNames = getBrokerNames(consumer);
        if (CollectionUtils.isEmpty(brokerNames)) {
            return false;
        }
        String[] lockKeys = brokerNames.stream()
                .map(broker -> buildWatchLockKey(consumer.getTopic(), broker))
                .toArray(String[]::new);
        List<String> locks = redis.mget(lockKeys);
        if (CollectionUtils.isEmpty(locks) || locks.size() != lockKeys.length) {
            return false;
        }
        for (String lock : locks) {
            if (lock == null) {
                return false;
            }
        }
        return true;
    }

    public Set<String> getBrokerNames(ConsumerProxy consumer) {
        Set<MessageQueue> mqs = null;
        try {
            mqs = consumer.fetchSubscribeMessageQueues();
        } catch (MQClientException e) {
            log.error("fetchSubscribeMessageQueues error, topic:{}", consumer.getTopic(), e);
        }
        if (CollectionUtils.isEmpty(mqs)) {
            return Collections.emptySet();
        }
        Set<String> brokerNames = new HashSet<>();
        for (MessageQueue mq : mqs) {
            brokerNames.add(mq.getBrokerName());
        }
        return brokerNames;
    }

    /**
     * 长轮询发起watch
     */
    public void watch(ConsumerProxy consumer, List<ConsumerQueueOffset> consumerQueueOffsets) {
        if (shutdown) {
            return;
        }
        List<WatchTask> watchTasks = buildWatchTasks(consumer.getTopic(), consumerQueueOffsets);
        if (watchTasks.isEmpty()) {
            return;
        }
        List<WatchTask> lockedTasks = lockWatch(consumer, watchTasks);
        if (lockedTasks.isEmpty()) {
            return;
        }
        startWatch(lockedTasks, consumer);
    }

    /**
     * 对所有broker发起watch锁
     */
    public List<WatchTask> lockWatch(ConsumerProxy consumer, List<WatchTask> watchTasks) {
        try {
            List<WatchTask> needWatchTasks = getNeedWatchTasks(consumer, watchTasks);
            if (CollectionUtils.isEmpty(needWatchTasks)) {
                return Collections.emptyList();
            }
            // 校验是否有watch锁
            Map<String, String> keyValueMap = new LinkedHashMap<>();
            for (WatchTask watchTask : needWatchTasks) {
                keyValueMap.put(watchTask.getLockKey(), CommonUtil.IP);
            }
            long lockTtlMillis = consumer.getConsumerTimeoutMillisWhenSuspend() + WATCH_LOCK_TTL_EXTRA_MILLIS;
            Map<String, Object> resultMap = redis.mset(keyValueMap, SetParams.setParams().nx().px((int) lockTtlMillis));
            if (CollectionUtils.isEmpty(resultMap)) {
                return Collections.emptyList();
            }
            List<WatchTask> lockedTasks = new ArrayList<>();
            for (WatchTask watchTask : needWatchTasks) {
                if ("OK".equals(resultMap.get(watchTask.getLockKey()))) {
                    String lockKey = watchTask.getLockKey();
                    watchLockKeySet.add(lockKey);
                    if (shutdown) {
                        releaseWatchLockKey(lockKey);
                    } else {
                        lockedTasks.add(watchTask);
                    }
                }
            }
            return lockedTasks;
        } catch (Throwable e) {
            log.error("lockWatch error, topic:{} consumer:{}", consumer.getTopic(), consumer.getGroup(), e);
            return Collections.emptyList();
        }
    }

    /**
     * 获取需要watch的任务
     */
    public List<WatchTask> getNeedWatchTasks(ConsumerProxy consumer, List<WatchTask> watchTasks) {
        String[] lockKeys = watchTasks.stream()
                .map(task -> consumer.buildNewerMaxOffsetLockKey(task.getBrokerName()))
                .toArray(String[]::new);
        List<String> values = redis.mget(lockKeys);
        if (CollectionUtils.isEmpty(values)) {
            return watchTasks;
        }
        List<WatchTask> needWatchTasks = new ArrayList<>();
        for (int i = 0; i < watchTasks.size(); i++) {
            String value = values.get(i);
            if (value == null) {
                needWatchTasks.add(watchTasks.get(i));
            }
        }
        return needWatchTasks;
    }

    /**
     * 对所有broker发起watch
     */
    public void startWatch(Collection<WatchTask> watchTasks, ConsumerProxy consumer) {
        for (WatchTask watchTask : watchTasks) {
            String watchThreadName = "watch-" + consumer.getTopic() + "-" + watchTask.getBrokerName() + "-vt-";
            try {
                watchTaskStarter.accept(watchThreadName, () -> startWatch(watchTask, consumer));
            } catch (Exception e) {
                log.error("startWatch error, key:{}", watchTask.getLockKey(), e);
                releaseWatchLockKey(watchTask.getLockKey());
            }
        }
    }

    /**
     * 对单个broker发起watch，返回非null表示有新消息或master上线，刷新该broker的nmx并唤醒等待请求
     */
    public void startWatch(WatchTask watchTask, ConsumerProxy consumer) {
        long start = System.currentTimeMillis();
        String topic = consumer.getTopic();
        String brokerName = watchTask.getBrokerName();
        String result = "error";
        try {
            // 随机增加0-1秒，避免所有broker同时通知
            long brokerSuspendMaxTimeMillis = (long) (consumer.getBrokerSuspendMaxTimeMillis() + Math.random() * 1000);
            TopicWatchResponseHeader resp = consumer.consumer().watch(topic, brokerName, watchTask.getSnapshot(),
                    consumer.getConsumerTimeoutMillisWhenSuspend(), brokerSuspendMaxTimeMillis);
            if (resp == null) {
                log.info("watch timeout:{}ms, topic:{} broker:{} offset:{}", System.currentTimeMillis() - start,
                        topic, brokerName, watchTask.getSnapshot());
                result = "timeout";
                return;
            }
            // queueId>=0表示明确有新消息，直接用返回头刷新该队列的nmx
            // queueId=-1为master上线唤醒，不知道具体队列，仅唤醒等待请求，由后续choose及兜底机制处理
            if (resp.getQueueId() != null && resp.getQueueId() >= 0 && resp.getOffset() != null) {
                log.debug("watch found new msg, topic:{} broker:{} queueId:{} offset:{}", topic, brokerName, resp.getQueueId(), resp.getOffset());
                result = "found";
                MessageQueue mq = new MessageQueue(topic, brokerName, resp.getQueueId());
                consumerManager.updateNewerMaxOffsetByWatch(consumer, mq);
            } else {
                log.info("watch awakened by master online, topic:{} broker:{}", topic, brokerName);
                result = "masterOnline";
                MessageQueue mq = new MessageQueue(topic, brokerName, 0);
                consumerManager.updateNewerMaxOffsetByWatch(consumer, mq);
            }
        } catch (MQBrokerException e) {
            if (e.getResponseCode() == ResponseCode.POLLING_FULL) {
                result = "duplicate";
                log.warn("watch already active, topic:{} broker:{} snapshot:{}", topic, brokerName, watchTask.getSnapshot());
            } else {
                log.error("watch broker error, topic:{} broker:{} snapshot:{}", topic, brokerName, watchTask.getSnapshot(), e);
            }
        } catch (Throwable e) {
            log.error("watch broker error, topic:{} broker:{} snapshot:{}", topic, brokerName, watchTask.getSnapshot(), e);
        } finally {
            String metricTopic = consumer.isLmqConsumer() ? consumer.getParentTopic() : topic;
            Metrics.timer("custom_watch_topic_cost", "topic", metricTopic, "broker", brokerName, "result", result)
                    .record(System.currentTimeMillis() - start, TimeUnit.MILLISECONDS);
            releaseWatchLockKey(watchTask.getLockKey());
            publish(topic);
            onWatchNotify(topic);
        }
    }

    public void publish(String topic) {
        try {
            redis.publish(WATCH_NOTIFY_CHANNEL, topic + SPLITER + CommonUtil.IP);
        } catch (Exception e) {
            log.error("watch publish notify error, topic:{}", topic, e);
        }
    }

    public void releaseWatchLockKey(String key) {
        try {
            String lockValue = redis.get(key);
            if (CommonUtil.IP.equals(lockValue)) {
                redis.del(key);
                watchLockKeySet.remove(key);
            } else {
                log.warn("watch lock key not match, key:{} lockValue:{}", key, lockValue);
            }
        } catch (Exception e) {
            log.error("release watch lock key error, key:{}", key, e);
        }
    }

    public List<WatchTask> buildWatchTasks(String topic, List<ConsumerQueueOffset> consumerQueueOffsets) {
        if (CollectionUtils.isEmpty(consumerQueueOffsets)) {
            return Collections.emptyList();
        }
        return new ArrayList<>(buildWatchTaskMap(topic, consumerQueueOffsets).values());
    }

    public Map<String, WatchTask> buildWatchTaskMap(String topic, List<ConsumerQueueOffset> consumerQueueOffsets) {
        if (CollectionUtils.isEmpty(consumerQueueOffsets)) {
            return Collections.emptyMap();
        }
        Map<String, WatchTask> taskByBroker = new HashMap<>();
        for (ConsumerQueueOffset queueOffset : consumerQueueOffsets) {
            MessageQueue mq = queueOffset.getMessageQueue();
            WatchTask watchTask = taskByBroker.computeIfAbsent(mq.getBrokerName(),
                    broker -> new WatchTask(broker, buildWatchLockKey(topic, broker)));
            watchTask.addOffset(mq.getQueueId(), queueOffset.chooseMaxOffset());
        }
        return taskByBroker;
    }

    public static final class WatchTask {
        private final String brokerName;
        private final String lockKey;
        private final Map<Integer, Long> snapshot = new HashMap<>();

        WatchTask(String brokerName, String lockKey) {
            this.brokerName = brokerName;
            this.lockKey = lockKey;
        }

        void addOffset(int queueId, long offset) {
            snapshot.put(queueId, offset);
        }

        public String getBrokerName() {
            return brokerName;
        }

        public String getLockKey() {
            return lockKey;
        }

        public Map<Integer, Long> getSnapshot() {
            return snapshot;
        }
    }

    public String buildWatchLockKey(String topic, String broker) {
        return WATCH_LOCK + SPLITER + "{" + topic + "}" + SPLITER + broker;
    }

    public void onWatchNotify(String topic) {
        watchMap.compute(topic, (key, latch) -> {
            if (latch != null) {
                latch.countDown();
            }
            return new CountDownLatch(1);
        });
    }

    public void shutdown() {
        shutdown = true;
        watchLockKeySet.forEach(this::releaseWatchLockKey);
        watchMap.forEach((topic, latch) -> latch.countDown());
        jedisPubSub.unsubscribe(WATCH_NOTIFY_CHANNEL);
        log.info("watch shutdown complete");
    }

    @PostConstruct
    public void init() {
        jedisPubSub = new JedisPubSub() {
            @Override
            public void onMessage(String channel, String message) {
                log.debug("watch notify, channel:{}, message:{}", channel, message);
                String[] msgArray = message.split(SPLITER);
                if (msgArray.length != 2) {
                    log.warn("watch notify message format error, message:{}", message);
                    return;
                }
                onWatchNotify(msgArray[0]);
            }

            @Override
            public void onSubscribe(String channel, int subscribedChannels) {
                log.info("watch subscribe success, channel:{}, subscribedChannels:{}", channel, subscribedChannels);
            }

            @Override
            public void onUnsubscribe(String channel, int subscribedChannels) {
                log.info("watch unsubscribe, channel:{}, subscribedChannels:{}", channel, subscribedChannels);
            }
        };
        Thread.ofVirtual().name("watch-subscribe-vt").start(() -> {
            while (!shutdown) {
                try {
                    subscribeWatchNotify();
                } catch (Exception e) {
                    log.error("subscribe watch notify error", e);
                }
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    log.error("subscribe watch notify sleep error", e);
                }
            }
            log.info("watch subscribe thread exit");
        });
    }

    public void subscribeWatchNotify() {
        log.info("watch subscribe thread start");
        redis.subscribe(jedisPubSub, WATCH_NOTIFY_CHANNEL);
    }

    public void removeWatch(String topic) {
        watchMap.remove(topic);
    }

    public ConcurrentMap<String, CountDownLatch> getWatchMap() {
        return watchMap;
    }

    public ConcurrentSkipListSet<String> getWatchLockKeySet() {
        return watchLockKeySet;
    }

    public void setShutdown(boolean shutdown) {
        this.shutdown = shutdown;
    }

    /**
     * Package-private test hook for making watch() task submission
     * deterministic. Normal application code uses the virtual-thread default.
     */
    void setWatchTaskStarter(BiConsumer<String, Runnable> watchTaskStarter) {
        this.watchTaskStarter = Objects.requireNonNull(watchTaskStarter, "watchTaskStarter");
    }
}
