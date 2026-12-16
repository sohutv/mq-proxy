package com.sohu.tv.mq.proxy.consumer.rocketmq;

import com.sohu.tv.mq.proxy.consumer.model.ConsumerQueueOffset;
import com.sohu.tv.mq.proxy.consumer.model.FetchRequest;
import com.sohu.tv.mq.proxy.consumer.rocketmq.ConsumerManager.ConsumerProxy;
import com.sohu.tv.mq.proxy.consumer.rocketmq.TopicWatchManager.WatchTask;
import com.sohu.tv.mq.proxy.store.IRedis;
import com.sohu.tv.mq.util.CommonUtil;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.apache.rocketmq.remoting.protocol.ResponseCode;
import org.apache.rocketmq.remoting.protocol.header.TopicWatchResponseHeader;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.params.SetParams;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * TopicWatchManager 的 mock 单元测试。
 */
public class TopicWatchManagerTest {
    private static final String LMQ_TOPIC = "%LMQ%parent-topic$lite-topic";
    private IRedis redis;
    private ConsumerManager consumerManager;
    private TopicWatchManager manager;
    private ConsumerProxy consumer;
    private FetchRequest request;

    @Before
    public void setUp() {
        redis = mock(IRedis.class);
        consumerManager = mock(ConsumerManager.class);
        manager = new TopicWatchManager();
        ReflectionTestUtils.setField(manager, "redis", redis);
        ReflectionTestUtils.setField(manager, "consumerManager", consumerManager);
        manager.setWatchTaskStarter((name, task) -> task.run());
        ReflectionTestUtils.setField(manager, "redis", redis);
        consumer = mock(ConsumerProxy.class, RETURNS_DEEP_STUBS);
        when(consumer.getTopic()).thenReturn("topic-a");
        when(consumer.getConsumerTimeoutMillisWhenSuspend()).thenReturn(100L);
        request = new FetchRequest();
        request.setTopic("topic-a");
        request.setConsumer("consumer-a");
    }

    @Test
    public void buildKeyUsesTopicHashTagAndBrokerSuffix() {
        Assert.assertEquals("wl:{topic-a}:broker-a", manager.buildWatchLockKey("topic-a", "broker-a"));
    }

    @Test
    public void buildWatchTasksGroupsQueuesByBrokerAndKeepsTaskData() {
        Map<String, WatchTask> tasks = manager.buildWatchTaskMap("topic-a", Arrays.asList(
                offset(mq("broker-a", 0), 1, 9),
                offset(mq("broker-a", 1), 10, -1),
                offset(mq("broker-b", 0), 20, 21)));

        Assert.assertEquals(2, tasks.size());
        WatchTask brokerATask = tasks.get("broker-a");
        Assert.assertEquals("broker-a", brokerATask.getBrokerName());
        Assert.assertEquals("wl:{topic-a}:broker-a", brokerATask.getLockKey());
        Assert.assertEquals(2, brokerATask.getSnapshot().size());
        Assert.assertEquals(Long.valueOf(9), brokerATask.getSnapshot().get(0));
        Assert.assertEquals(Long.valueOf(10), brokerATask.getSnapshot().get(1));

        WatchTask brokerBTask = tasks.get("broker-b");
        Assert.assertEquals("broker-b", brokerBTask.getBrokerName());
        Assert.assertEquals("wl:{topic-a}:broker-b", brokerBTask.getLockKey());
        Assert.assertEquals(Collections.singletonMap(0, 21L), brokerBTask.getSnapshot());
    }

    @Test
    public void buildLmqWatchTasksKeepsLogicalQueueAndGroupsByBroker() {
        Map<String, WatchTask> tasks = manager.buildWatchTaskMap(LMQ_TOPIC, Arrays.asList(
                offset(mq(LMQ_TOPIC, "broker-a", 0), 0, -1),
                offset(mq(LMQ_TOPIC, "broker-b", 0), 12, 15)));

        Assert.assertEquals(2, tasks.size());
        Assert.assertEquals(Collections.singletonMap(0, 0L), tasks.get("broker-a").getSnapshot());
        Assert.assertEquals(Collections.singletonMap(0, 15L), tasks.get("broker-b").getSnapshot());
        Assert.assertEquals(manager.buildWatchLockKey(LMQ_TOPIC, "broker-a"),
                tasks.get("broker-a").getLockKey());
    }

    @Test
    public void watchLmqCreatesOneTaskPerBrokerWithLogicalQueueSnapshot() throws Exception {
        ConsumerProxy lmqConsumer = consumer(LMQ_TOPIC);
        String brokerAKey = manager.buildWatchLockKey(LMQ_TOPIC, "broker-a");
        String brokerBKey = manager.buildWatchLockKey(LMQ_TOPIC, "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(brokerAKey, "OK");
        lockResults.put(brokerBKey, "OK");
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);
        when(redis.get(anyString())).thenReturn(CommonUtil.IP);
        when(lmqConsumer.consumer().watch(eq(LMQ_TOPIC), anyString(), anyMap())).thenReturn(null);

        manager.watch(lmqConsumer, Arrays.asList(
                offset(mq(LMQ_TOPIC, "broker-a", 0), 0, -1),
                offset(mq(LMQ_TOPIC, "broker-b", 0), 8, 11)));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Integer, Long>> snapshots = ArgumentCaptor.forClass(Map.class);
        verify(lmqConsumer.consumer(), times(2)).watch(eq(LMQ_TOPIC), anyString(), snapshots.capture());
        Assert.assertTrue(snapshots.getAllValues().contains(Collections.singletonMap(0, 0L)));
        Assert.assertTrue(snapshots.getAllValues().contains(Collections.singletonMap(0, 11L)));
        verify(redis).del(brokerAKey);
        verify(redis).del(brokerBKey);
    }

    @Test
    public void buildWatchTasksReturnsEmptyCollectionForNullOrEmptyOffsets() {
        Assert.assertTrue(manager.buildWatchTasks("topic-a", null).isEmpty());
        Assert.assertTrue(manager.buildWatchTasks("topic-a", Collections.emptyList()).isEmpty());
    }

    @Test
    public void lockWatchReturnsOriginalTasksOnlyForAcquiredLocks() {
        TopicWatchManager.WatchTask brokerATask = watchTask("broker-a", 0, 10L);
        TopicWatchManager.WatchTask brokerBTask = watchTask("broker-b", 1, 20L);
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(brokerATask.getLockKey(), null);
        lockResults.put(brokerBTask.getLockKey(), "OK");
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);

        List<TopicWatchManager.WatchTask> lockedTasks =
                manager.lockWatch(consumer, Arrays.asList(brokerATask, brokerBTask));

        Assert.assertEquals(1, lockedTasks.size());
        Assert.assertSame(brokerBTask, lockedTasks.get(0));
        Map<String, String> expectedLocks = new LinkedHashMap<>();
        expectedLocks.put(brokerATask.getLockKey(), CommonUtil.IP);
        expectedLocks.put(brokerBTask.getLockKey(), CommonUtil.IP);
        verify(redis).mset(eq(expectedLocks), any(SetParams.class));
    }

    @Test
    public void startWatchUsesBrokerSnapshotAndLockKeyFromWatchTask() throws Exception {
        String lockKey = "custom-watch-lock-key";
        TopicWatchManager.WatchTask watchTask = new TopicWatchManager.WatchTask("broker-a", lockKey);
        watchTask.addOffset(3, 30L);
        AtomicReference<String> threadName = new AtomicReference<>();
        manager.setWatchTaskStarter((name, task) -> {
            threadName.set(name);
            task.run();
        });
        when(redis.get(lockKey)).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap())).thenReturn(null);

        manager.startWatch(Collections.singletonList(watchTask), consumer);

        Assert.assertEquals("watch-topic-a-broker-a-vt-", threadName.get());
        verify(consumer.consumer()).watch("topic-a", "broker-a", Collections.singletonMap(3, 30L));
        verify(redis).get(lockKey);
        verify(redis).del(lockKey);
        Assert.assertFalse(manager.getWatchLockKeySet().contains(lockKey));
    }

    @Test
    public void brokerNamesAndLockDetectionHandleBoundaries() throws Exception {
        when(consumer.fetchSubscribeMessageQueues()).thenReturn(new HashSet<>(Arrays.asList(
                mq("broker-a", 0), mq("broker-a", 1), mq("broker-b", 0))));
        Assert.assertEquals(new HashSet<>(Arrays.asList("broker-a", "broker-b")), manager.getBrokerNames(consumer));
        when(redis.mget(any(String[].class))).thenReturn(Arrays.asList("a", "b"));
        Assert.assertTrue(manager.hasWatchLock(consumer));
        when(redis.mget(any(String[].class))).thenReturn(Arrays.asList("a", null));
        Assert.assertFalse(manager.hasWatchLock(consumer));
        when(redis.mget(any(String[].class))).thenReturn(null);
        Assert.assertFalse(manager.hasWatchLock(consumer));
    }

    @Test
    public void waitWatchSkipsUnsupportedRequestsAndNoLock() throws Exception {
        request.setStartTime(1);
        request.setEndTime(2);
        manager.waitWatch(request, consumer);
        verifyNoInteractions(redis);
        request.setStartTime(0);
        request.setEndTime(0);
        request.setLiteTopic("lmq");
        manager.waitWatch(request, consumer);
        verifyNoInteractions(redis);
        request.setLiteTopic(null);
        manager.setShutdown(true);
        manager.waitWatch(request, consumer);
        verifyNoInteractions(redis);
        manager.setShutdown(false);
        when(consumer.fetchSubscribeMessageQueues()).thenReturn(Collections.singleton(mq("broker-a", 0)));
        when(redis.mget(any(String[].class))).thenReturn(Collections.singletonList(null));
        manager.waitWatch(request, consumer);
        Assert.assertNotNull(manager.getWatchMap().get("topic-a"));
        Assert.assertEquals(1L, manager.getWatchMap().get("topic-a").getCount());
    }

    @Test
    public void lmqWatchIsAllowedWhenConsumerWatchIsEnabled() {
        FetchRequest lmqRequest = requestFor(LMQ_TOPIC);
        lmqRequest.setLiteTopic("lite-topic");
        when(consumer.isWatchEnabled()).thenReturn(true);

        Assert.assertFalse(manager.noNeedWatch(lmqRequest, consumer));
    }

    @Test
    public void waitWatchNotificationWakesAndReplacesState() throws Exception {
        lockedTopic();
        Thread waiter = Thread.ofVirtual().start(() -> manager.waitWatch(request, consumer));
        awaitLatch("topic-a");
        CountDownLatch oldLatch = manager.getWatchMap().get("topic-a");
        manager.onWatchNotify("topic-a");
        waiter.join(1000);
        Assert.assertFalse(waiter.isAlive());
        CountDownLatch nextLatch = manager.getWatchMap().get("topic-a");
        Assert.assertNotNull(nextLatch);
        Assert.assertNotSame(oldLatch, nextLatch);
        Assert.assertEquals(0L, oldLatch.getCount());
        Assert.assertEquals(1L, nextLatch.getCount());
        manager.onWatchNotify("topic-a");
        Assert.assertEquals(0L, nextLatch.getCount());
        Assert.assertNotSame(nextLatch, manager.getWatchMap().get("topic-a"));
    }

    @Test
    public void waitWatchTimesOutButKeepsCurrentGenerationForOtherWaiters() throws Exception {
        lockedTopic();
        long start = System.nanoTime();
        manager.waitWatch(request, consumer);
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Assert.assertTrue("waitWatch should use its bounded timeout", elapsed >= 850);
        CountDownLatch state = manager.getWatchMap().get("topic-a");
        Assert.assertNotNull(state);
        Assert.assertEquals(1L, state.getCount());
    }

    @Test
    public void interruptedWaitExitsAndLeavesGeneration() throws Exception {
        lockedTopic();
        AtomicReference<Thread> current = new AtomicReference<>();
        Thread waiter = Thread.ofVirtual().start(() -> {
            current.set(Thread.currentThread());
            manager.waitWatch(request, consumer);
        });
        awaitLatch("topic-a");
        current.get().interrupt();
        waiter.join(500);
        Assert.assertFalse(waiter.isAlive());
        Assert.assertNotNull(manager.getWatchMap().get("topic-a"));
    }

    @Test
    public void concurrentWaitersShareLatchAndWakeTogether() throws Exception {
        lockedTopic();
        int n = 8;
        CountDownLatch entered = new CountDownLatch(n);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < n; i++)
            threads.add(Thread.ofVirtual().start(() -> {
                entered.countDown();
                manager.waitWatch(request, consumer);
            }));
        Assert.assertTrue(entered.await(1, TimeUnit.SECONDS));
        awaitLatch("topic-a");
        Assert.assertEquals(1, manager.getWatchMap().size());
        manager.onWatchNotify("topic-a");
        for (Thread t : threads) {
            t.join(1000);
            Assert.assertFalse(t.isAlive());
        }
        CountDownLatch nextLatch = manager.getWatchMap().get("topic-a");
        Assert.assertNotNull(nextLatch);
        Assert.assertEquals(1L, nextLatch.getCount());
    }

    @Test
    public void waiterCreatedAfterNotificationUsesNextGeneration() throws Exception {
        lockedTopic();
        Thread first = Thread.ofVirtual().start(() -> manager.waitWatch(request, consumer));
        awaitLatch("topic-a");
        CountDownLatch firstState = manager.getWatchMap().get("topic-a");

        manager.onWatchNotify("topic-a");
        first.join(500);
        Assert.assertFalse(first.isAlive());

        CountDownLatch secondState = manager.getWatchMap().get("topic-a");
        Assert.assertNotSame(firstState, secondState);
        Thread second = Thread.ofVirtual().start(() -> manager.waitWatch(request, consumer));
        awaitThreadWaiting(second);
        Assert.assertTrue("new waiter must wait on the next state", second.isAlive());

        manager.onWatchNotify("topic-a");
        second.join(500);
        Assert.assertFalse(second.isAlive());
        Assert.assertEquals(0L, secondState.getCount());
        Assert.assertEquals(1L, manager.getWatchMap().get("topic-a").getCount());
    }

    @Test
    public void concurrentNotificationsAtomicallySignalAndReplaceState() throws Exception {
        lockedTopic();
        Thread waiter = Thread.ofVirtual().start(() -> manager.waitWatch(request, consumer));
        awaitLatch("topic-a");
        CountDownLatch initial = manager.getWatchMap().get("topic-a");

        CountDownLatch start = new CountDownLatch(1);
        Thread n1 = Thread.ofVirtual().start(() -> awaitAndNotify(start));
        Thread n2 = Thread.ofVirtual().start(() -> awaitAndNotify(start));
        start.countDown();
        n1.join(500);
        n2.join(500);
        waiter.join(500);

        Assert.assertFalse(waiter.isAlive());
        Assert.assertEquals(0L, initial.getCount());
        Assert.assertNotSame(initial, manager.getWatchMap().get("topic-a"));
        Assert.assertEquals(1L, manager.getWatchMap().get("topic-a").getCount());
    }

    @Test
    public void differentInstancesWatchDifferentBrokersAndPubSubWakesBothInstances() throws Exception {
        // 模拟两个 proxy 实例：实例 1 负责 broker-a，实例 2 负责 broker-b。
        IRedis redis1 = mock(IRedis.class);
        IRedis redis2 = mock(IRedis.class);
        ConsumerManager consumerManager1 = mock(ConsumerManager.class);
        ConsumerManager consumerManager2 = mock(ConsumerManager.class);
        TopicWatchManager manager1 = spy(newManager(redis1, consumerManager1));
        TopicWatchManager manager2 = spy(newManager(redis2, consumerManager2));
        ConsumerProxy consumer1 = consumer("topic-a");
        ConsumerProxy consumer2 = consumer("topic-a");

        Map<String, Object> brokerALocks = Collections.singletonMap(
                manager1.buildWatchLockKey("topic-a", "broker-a"), "OK");
        Map<String, Object> brokerBLocks = Collections.singletonMap(
                manager2.buildWatchLockKey("topic-a", "broker-b"), "OK");
        when(redis1.mset(anyMap(), any(SetParams.class))).thenReturn(brokerALocks);
        when(redis2.mset(anyMap(), any(SetParams.class))).thenReturn(brokerBLocks);
        when(redis1.get(manager1.buildWatchLockKey("topic-a", "broker-a"))).thenReturn(CommonUtil.IP);
        when(redis2.get(manager2.buildWatchLockKey("topic-a", "broker-b"))).thenReturn(CommonUtil.IP);
        ReflectionTestUtils.setField(manager1, "jedisPubSub", forwardingSubscription(manager1));
        ReflectionTestUtils.setField(manager2, "jedisPubSub", forwardingSubscription(manager2));

        AtomicReference<JedisPubSub> subscription1 = new AtomicReference<>();
        AtomicReference<JedisPubSub> subscription2 = new AtomicReference<>();
        doAnswer(invocation -> {
            subscription1.set(invocation.getArgument(0));
            return null;
        }).when(redis1).subscribe(any(JedisPubSub.class), eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL));
        doAnswer(invocation -> {
            subscription2.set(invocation.getArgument(0));
            return null;
        }).when(redis2).subscribe(any(JedisPubSub.class), eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL));
        manager1.subscribeWatchNotify();
        manager2.subscribeWatchNotify();

        // 模拟 Redis 将任一实例发布的消息广播给两个实例的订阅回调。
        doAnswer(invocation -> {
            String message = invocation.getArgument(1);
            if (subscription1.get() != null) {
                subscription1.get().onMessage(TopicWatchManager.WATCH_NOTIFY_CHANNEL, message);
            }
            if (subscription2.get() != null) {
                subscription2.get().onMessage(TopicWatchManager.WATCH_NOTIFY_CHANNEL, message);
            }
            return null;
        }).when(redis1).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
        doAnswer(invocation -> {
            String message = invocation.getArgument(1);
            if (subscription1.get() != null) {
                subscription1.get().onMessage(TopicWatchManager.WATCH_NOTIFY_CHANNEL, message);
            }
            if (subscription2.get() != null) {
                subscription2.get().onMessage(TopicWatchManager.WATCH_NOTIFY_CHANNEL, message);
            }
            return null;
        }).when(redis2).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());

        CountDownLatch brokerWatchEntered = new CountDownLatch(2);
        CountDownLatch releaseBrokerAWatch = new CountDownLatch(1);
        CountDownLatch releaseBrokerBWatch = new CountDownLatch(1);
        when(consumer1.consumer().watch(eq("topic-a"), eq("broker-a"), anyMap())).thenAnswer(invocation -> {
            brokerWatchEntered.countDown();
            releaseBrokerAWatch.await(5, TimeUnit.SECONDS);
            return null;
        });
        when(consumer2.consumer().watch(eq("topic-a"), eq("broker-b"), anyMap())).thenAnswer(invocation -> {
            brokerWatchEntered.countDown();
            releaseBrokerBWatch.await(5, TimeUnit.SECONDS);
            return null;
        });

        Thread watch1 = Thread.ofVirtual().start(() -> manager1.watch(consumer1,
                Collections.singletonList(offset(mq("broker-a", 0), 1, -1))));
        Thread watch2 = Thread.ofVirtual().start(() -> manager2.watch(consumer2,
                Collections.singletonList(offset(mq("broker-b", 0), 1, -1))));
        Assert.assertTrue("both broker watches did not start", brokerWatchEntered.await(1, TimeUnit.SECONDS));

        // 两个实例各有一个等待请求；通知应分别唤醒本机及其他实例的等待者。
        prepareLockedTopic(manager1, redis1, consumer1, "broker-a");
        prepareLockedTopic(manager2, redis2, consumer2, "broker-b");
        Thread waiter1 = Thread.ofVirtual().start(() -> manager1.waitWatch(requestFor("topic-a"), consumer1));
        Thread waiter2 = Thread.ofVirtual().start(() -> manager2.waitWatch(requestFor("topic-a"), consumer2));
        awaitLatch(manager1, "topic-a");
        awaitLatch(manager2, "topic-a");
        CountDownLatch firstWaiter = manager1.getWatchMap().get("topic-a");
        CountDownLatch secondWaiter = manager2.getWatchMap().get("topic-a");

        // 先完成 broker-a。broker-b 的 watch 仍阻塞，因此其 waiter 只能靠 broker-a
        // 发布的跨实例 Pub/Sub 通知被唤醒，而不能依赖自身 startWatch 的 finally 通知。
        releaseBrokerAWatch.countDown();
        watch1.join(1000);
        Assert.assertFalse(watch1.isAlive());
        Assert.assertNotNull(subscription1.get());
        Assert.assertNotNull(subscription2.get());
        Assert.assertTrue(firstWaiter.await(1, TimeUnit.SECONDS));
        Assert.assertTrue(secondWaiter.await(1, TimeUnit.SECONDS));
        Assert.assertTrue("broker-b must still be waiting when the broadcast arrives", watch2.isAlive());
        waiter1.join(1000);
        waiter2.join(1000);
        Assert.assertFalse(waiter1.isAlive());
        Assert.assertFalse(waiter2.isAlive());
        Assert.assertNotNull(manager1.getWatchMap().get("topic-a"));
        Assert.assertNotNull(manager2.getWatchMap().get("topic-a"));

        // 再完成 broker-b，验证第二个实例自己的 watch 也能正常收尾并发布通知。
        releaseBrokerBWatch.countDown();
        watch2.join(1000);
        Assert.assertFalse(watch2.isAlive());
        verify(consumer1.consumer()).watch(eq("topic-a"), eq("broker-a"), anyMap());
        verify(consumer2.consumer()).watch(eq("topic-a"), eq("broker-b"), anyMap());
        verify(manager1, atLeastOnce()).publish("topic-a");
        verify(manager2, atLeastOnce()).publish("topic-a");
    }

    @Test
    public void waitWatchNotificationRaceDoesNotWaitOnReplacedState() throws Exception {
        lockedTopic();
        CountDownLatch mgetEntered = new CountDownLatch(1);
        CountDownLatch releaseMget = new CountDownLatch(1);
        CountDownLatch notificationDone = new CountDownLatch(1);
        when(redis.mget(any(String[].class))).thenAnswer(invocation -> {
            mgetEntered.countDown();
            Assert.assertTrue(releaseMget.await(1, TimeUnit.SECONDS));
            return Collections.singletonList("lock");
        });
        Thread notifier = Thread.ofVirtual().start(() -> {
            try {
                Assert.assertTrue(mgetEntered.await(1, TimeUnit.SECONDS));
                manager.onWatchNotify("topic-a");
                notificationDone.countDown();
                releaseMget.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Thread waiter = Thread.ofVirtual().start(() -> manager.waitWatch(request, consumer));
        Assert.assertTrue(mgetEntered.await(1, TimeUnit.SECONDS));
        Assert.assertTrue(notificationDone.await(1, TimeUnit.SECONDS));
        releaseMget.countDown();
        waiter.join(500);
        notifier.join(500);
        Assert.assertFalse("waiter waited despite notification racing with mget", waiter.isAlive());
        Assert.assertNotNull(manager.getWatchMap().get("topic-a"));
    }

    @Test
    public void watchCreatesPerBrokerOnlyForNxSuccessWithBrokerSnapshots() throws Exception {
        String brokerAKey = manager.buildWatchLockKey("topic-a", "broker-a");
        String brokerBKey = manager.buildWatchLockKey("topic-a", "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(brokerAKey, "OK");
        lockResults.put(brokerBKey, null);
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);
        when(redis.get(brokerAKey)).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap())).thenAnswer(invocation -> {
            return null;
        });
        manager.watch(consumer, Arrays.asList(
                offset(mq("broker-a", 0), 1, 9),
                offset(mq("broker-a", 1), 10, -1),
                offset(mq("broker-b", 0), 20, 21)));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<String, String>> lockMapCaptor = ArgumentCaptor.forClass(Map.class);
        verify(redis).mset(lockMapCaptor.capture(), any(SetParams.class));
        Assert.assertEquals(2, lockMapCaptor.getValue().size());
        Assert.assertEquals(CommonUtil.IP, lockMapCaptor.getValue().get(brokerAKey));
        Assert.assertEquals(CommonUtil.IP, lockMapCaptor.getValue().get(brokerBKey));
        verify(consumer.consumer(), times(1)).watch(anyString(), anyString(), anyMap());

        ArgumentCaptor<String> brokerCaptor = ArgumentCaptor.forClass(String.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Integer, Long>> snapshotCaptor = ArgumentCaptor.forClass(Map.class);
        verify(consumer.consumer()).watch(eq("topic-a"), brokerCaptor.capture(), snapshotCaptor.capture());
        Assert.assertEquals("broker-a", brokerCaptor.getValue());
        Assert.assertEquals(Long.valueOf(9), snapshotCaptor.getValue().get(0));
        Assert.assertEquals(Long.valueOf(10), snapshotCaptor.getValue().get(1));
    }

    @Test
    public void watchRedisLockFailureIsContainedAndDoesNotStartWatch() throws Exception {
        String key = manager.buildWatchLockKey("topic-a", "broker-a");
        when(redis.mset(anyMap(), any(SetParams.class)))
                .thenThrow(new RuntimeException("redis unavailable"));

        manager.watch(consumer, Collections.singletonList(offset(mq("broker-a", 0), 1, -1)));

        verify(redis).mset(eq(Collections.singletonMap(key, CommonUtil.IP)), any(SetParams.class));
        verify(redis, never()).get(anyString());
        verify(consumer.consumer(), never()).watch(anyString(), anyString(), anyMap());
        Assert.assertTrue(manager.getWatchLockKeySet().isEmpty());
    }

    @Test
    public void watchDoesNothingWhenMsetReturnsEmptyOrNoLockSucceeds() throws Exception {
        List<ConsumerQueueOffset> offsets = Collections.singletonList(offset(mq("broker-a", 0), 1, -1));
        when(redis.mset(anyMap(), any(SetParams.class)))
                .thenReturn(Collections.emptyMap())
                .thenReturn(Collections.singletonMap(
                        manager.buildWatchLockKey("topic-a", "broker-a"), null));

        manager.watch(consumer, offsets);
        manager.watch(consumer, offsets);

        verify(redis, times(2)).mset(anyMap(), any(SetParams.class));
        verify(consumer.consumer(), never()).watch(anyString(), anyString(), anyMap());
        Assert.assertTrue(manager.getWatchLockKeySet().isEmpty());
    }

    @Test
    public void watchDoesNothingAfterShutdown() {
        manager.setShutdown(true);
        manager.watch(consumer, Collections.singletonList(offset(mq("broker-a", 0), 1, -1)));
        verifyNoInteractions(redis);
    }

    @Test
    public void watchDoesNothingForEmptyOffsets() throws MQBrokerException, RemotingException, InterruptedException, MQClientException {
        manager.watch(consumer, Collections.emptyList());

        verifyNoInteractions(redis);
        verify(consumer.consumer(), never()).watch(anyString(), anyString(), anyMap());
    }

    @Test
    public void watchReleasesAllSuccessfulBatchLocksWhenShutdownChangesAfterMset() throws Exception {
        String keyA = manager.buildWatchLockKey("topic-a", "broker-a");
        String keyB = manager.buildWatchLockKey("topic-a", "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(keyA, "OK");
        lockResults.put(keyB, "OK");
        when(redis.mset(anyMap(), any(SetParams.class))).thenAnswer(invocation -> {
            manager.setShutdown(true);
            return lockResults;
        });
        when(redis.get(keyA)).thenReturn(CommonUtil.IP);
        when(redis.get(keyB)).thenReturn(CommonUtil.IP);

        manager.watch(consumer, Arrays.asList(
                offset(mq("broker-a", 0), 1, -1),
                offset(mq("broker-b", 0), 2, -1)));

        verify(redis).del(keyA);
        verify(redis).del(keyB);
        verify(consumer.consumer(), never()).watch(anyString(), anyString(), anyMap());
        Assert.assertTrue(manager.getWatchLockKeySet().isEmpty());
    }

    @Test
    public void startWatchBatchSubmissionFailureReleasesSuccessfulLocks() {
        String keyA = manager.buildWatchLockKey("topic-a", "broker-a");
        String keyB = manager.buildWatchLockKey("topic-a", "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(keyA, "OK");
        lockResults.put(keyB, "OK");
        when(redis.get(keyA)).thenReturn(CommonUtil.IP);
        when(redis.get(keyB)).thenReturn(CommonUtil.IP);
        manager.setWatchTaskStarter((name, task) -> {
            throw new RejectedExecutionException("task rejected");
        });
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);

        manager.watch(consumer, Arrays.asList(
                offset(mq("broker-a", 0), 1, -1),
                offset(mq("broker-b", 0), 2, -1)));

        verify(redis).del(keyA);
        verify(redis).del(keyB);
        Assert.assertTrue(manager.getWatchLockKeySet().isEmpty());
    }

    @Test
    public void laterSubmissionFailureDoesNotReleasePreviouslySubmittedWatchLock() {
        String keyA = manager.buildWatchLockKey("topic-a", "broker-a");
        String keyB = manager.buildWatchLockKey("topic-a", "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(keyA, "OK");
        lockResults.put(keyB, "OK");
        when(redis.get(keyB)).thenReturn(CommonUtil.IP);
        manager.setWatchTaskStarter((name, task) -> {
            if (name.contains("broker-b")) {
                throw new RejectedExecutionException("second task rejected");
            }
        });
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);

        manager.watch(consumer, Arrays.asList(
                offset(mq("broker-a", 0), 1, -1),
                offset(mq("broker-b", 0), 2, -1)));

        verify(redis, never()).del(keyA);
        verify(redis).del(keyB);
        Assert.assertTrue(manager.getWatchLockKeySet().contains(keyA));
        Assert.assertFalse(manager.getWatchLockKeySet().contains(keyB));
    }

    @Test
    public void partialNxFailureDoesNotStartWatchOrReleaseExistingSameMachineLock() throws Exception {
        String acquiredKey = manager.buildWatchLockKey("topic-a", "broker-a");
        String existingKey = manager.buildWatchLockKey("topic-a", "broker-b");
        Map<String, Object> lockResults = new LinkedHashMap<>();
        lockResults.put(acquiredKey, "OK");
        lockResults.put(existingKey, null);
        when(redis.mset(anyMap(), any(SetParams.class))).thenReturn(lockResults);
        when(redis.get(acquiredKey)).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap())).thenReturn(null);

        manager.watch(consumer, Arrays.asList(
                offset(mq("broker-a", 0), 1, -1),
                offset(mq("broker-b", 0), 2, -1)));

        verify(consumer.consumer()).watch(eq("topic-a"), eq("broker-a"), anyMap());
        verify(consumer.consumer(), never()).watch(eq("topic-a"), eq("broker-b"), anyMap());
        verify(redis, never()).get(existingKey);
        verify(redis, never()).del(existingKey);
    }

    @Test
    public void duplicateWatchReleasesLockAndNotifiesWithoutRefreshingOffsets() throws Exception {
        WatchTask task = watchTask("broker-a", 0, 100L);
        CountDownLatch waiting = new CountDownLatch(1);
        manager.getWatchMap().put("topic-a", waiting);
        manager.getWatchLockKeySet().add(task.getLockKey());
        when(redis.get(task.getLockKey())).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap()))
                .thenThrow(new MQBrokerException(ResponseCode.POLLING_FULL, "watch already active"));

        manager.startWatch(task, consumer);

        verifyNoInteractions(consumerManager);
        verify(redis).del(task.getLockKey());
        verify(redis).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
        Assert.assertNotSame(waiting, manager.getWatchMap().get("topic-a"));
        Assert.assertEquals(0L, waiting.getCount());
        Assert.assertFalse(manager.getWatchLockKeySet().contains(task.getLockKey()));
    }

    @Test
    public void duplicateLmqWatchReleasesLockAndNotifiesWithoutRefreshingOffsets() throws Exception {
        ConsumerProxy lmqConsumer = consumer(LMQ_TOPIC);
        WatchTask task = watchTask(LMQ_TOPIC, "broker-a", 0, 0L);
        CountDownLatch waiting = new CountDownLatch(1);
        manager.getWatchMap().put(LMQ_TOPIC, waiting);
        manager.getWatchLockKeySet().add(task.getLockKey());
        when(redis.get(task.getLockKey())).thenReturn(CommonUtil.IP);
        when(lmqConsumer.consumer().watch(eq(LMQ_TOPIC), eq("broker-a"), anyMap()))
                .thenThrow(new MQBrokerException(ResponseCode.POLLING_FULL, "watch already active"));

        manager.startWatch(task, lmqConsumer);

        verifyNoInteractions(consumerManager);
        verify(redis).del(task.getLockKey());
        verify(redis).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
        Assert.assertEquals(0L, waiting.getCount());
        Assert.assertFalse(manager.getWatchLockKeySet().contains(task.getLockKey()));
    }

    @Test
    public void otherBrokerErrorStillReleasesLockAndNotifiesWaiters() throws Exception {
        WatchTask task = watchTask("broker-a", 0, 100L);
        CountDownLatch waiting = new CountDownLatch(1);
        manager.getWatchMap().put("topic-a", waiting);
        when(redis.get(task.getLockKey())).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap()))
                .thenThrow(new MQBrokerException(ResponseCode.SYSTEM_ERROR, "broker error"));

        manager.startWatch(task, consumer);

        verifyNoInteractions(consumerManager);
        verify(redis).del(task.getLockKey());
        verify(redis).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
        Assert.assertEquals(0L, waiting.getCount());
    }

    @Test
    public void startWatchFoundMessageUpdatesOffsetAndAlwaysCleansUp() throws Exception {
        TopicWatchManager.WatchTask watchTask = watchTask("broker-a", 2, 100L);
        String key = watchTask.getLockKey();
        TopicWatchResponseHeader response = watchResponse(2, 123L);
        when(consumer.consumer().watch(eq("topic-a"), eq("broker-a"), anyMap())).thenReturn(response);
        when(redis.get(key)).thenReturn(CommonUtil.IP);

        manager.startWatch(watchTask, consumer);

        verify(consumerManager).updateNewerMaxOffsetByWatch(consumer, mq("broker-a", 2));
        verify(redis).del(key);
        manager.publish("topic-a");
        Assert.assertNotNull(manager.getWatchMap().get("topic-a"));
    }

    @Test
    public void startLmqWatchUsesResponseQueueAndCleansUp() throws Exception {
        ConsumerProxy lmqConsumer = consumer(LMQ_TOPIC);
        WatchTask task = watchTask(LMQ_TOPIC, "broker-a", 0, 0L);
        when(lmqConsumer.consumer().watch(eq(LMQ_TOPIC), eq("broker-a"), anyMap()))
                .thenReturn(watchResponse(0, 7L));
        when(redis.get(task.getLockKey())).thenReturn(CommonUtil.IP);

        manager.startWatch(task, lmqConsumer);

        verify(consumerManager).updateNewerMaxOffsetByWatch(lmqConsumer,
                mq(LMQ_TOPIC, "broker-a", 0));
        verify(redis).del(task.getLockKey());
        verify(redis).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
    }

    @Test
    public void lmqWatchTimeoutReleasesLockAndNotifiesWithoutRefreshingOffsets() throws Exception {
        ConsumerProxy lmqConsumer = consumer(LMQ_TOPIC);
        WatchTask task = watchTask(LMQ_TOPIC, "broker-a", 0, 0L);
        CountDownLatch waiting = new CountDownLatch(1);
        manager.getWatchMap().put(LMQ_TOPIC, waiting);
        when(lmqConsumer.consumer().watch(eq(LMQ_TOPIC), eq("broker-a"), anyMap())).thenReturn(null);
        when(redis.get(task.getLockKey())).thenReturn(CommonUtil.IP);

        manager.startWatch(task, lmqConsumer);

        verifyNoInteractions(consumerManager);
        verify(redis).del(task.getLockKey());
        verify(redis).publish(eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL), anyString());
        Assert.assertEquals(0L, waiting.getCount());
    }

    @Test
    public void startWatchMasterOnlineAndIncompleteRefreshWhileTimeoutAndExceptionOnlyNotify() throws Exception {
        TopicWatchManager.WatchTask watchTask = watchTask("broker-a", 0, 0L);
        String key = watchTask.getLockKey();
        when(redis.get(key)).thenReturn(CommonUtil.IP);
        when(consumer.consumer().watch(anyString(), anyString(), anyMap()))
                .thenReturn(null)
                .thenReturn(watchResponse(-1, 1L))
                .thenReturn(watchResponse(2, null))
                .thenThrow(new MQClientException("watch failed", null));

        for (int i = 0; i < 4; i++) {
            manager.startWatch(watchTask, consumer);
        }

        verify(consumerManager, times(2)).updateNewerMaxOffsetByWatch(consumer, mq("broker-a", 0));
        verify(redis, times(4)).del(key);
        for (int i = 0; i < 4; i++) {
            manager.publish("topic-a");
        }
    }

    @Test
    public void releaseSingleLockDeletesOnlyCurrentMachineValue() {
        String localKey = manager.buildWatchLockKey("topic-a", "broker-a");
        String otherKey = manager.buildWatchLockKey("topic-a", "broker-b");
        when(redis.get(localKey)).thenReturn(CommonUtil.IP);
        when(redis.get(otherKey)).thenReturn("other-machine");
        manager.getWatchLockKeySet().add(localKey);

        manager.releaseWatchLockKey(localKey);
        manager.releaseWatchLockKey(otherKey);

        verify(redis).del(localKey);
        verify(redis, never()).del(otherKey);
        Assert.assertFalse(manager.getWatchLockKeySet().contains(localKey));
    }

    @Test
    public void subscribeCallbackForwardsNotification() {
        JedisPubSub subscription = forwardingSubscription(manager);
        ReflectionTestUtils.setField(manager, "jedisPubSub", subscription);
        AtomicReference<JedisPubSub> subscribed = new AtomicReference<>();
        doAnswer(invocation -> {
            subscribed.set(invocation.getArgument(0));
            return null;
        }).when(redis).subscribe(any(JedisPubSub.class), eq(TopicWatchManager.WATCH_NOTIFY_CHANNEL));

        manager.subscribeWatchNotify();
        subscribed.get().onMessage(TopicWatchManager.WATCH_NOTIFY_CHANNEL, "topic-a");

        Assert.assertSame(subscription, subscribed.get());
        Assert.assertNotNull(manager.getWatchMap().get("topic-a"));
    }

    @Test
    public void shutdownReleasesTrackedLocksWakesWaitersAndUnsubscribes() throws Exception {
        String key = manager.buildWatchLockKey("topic-a", "broker-a");
        when(redis.get(key)).thenReturn(CommonUtil.IP);
        manager.getWatchLockKeySet().add(key);
        CountDownLatch state = new CountDownLatch(1);
        manager.getWatchMap().put("topic-a", state);
        JedisPubSub subscription = mock(JedisPubSub.class);
        ReflectionTestUtils.setField(manager, "jedisPubSub", subscription);

        manager.shutdown();

        Assert.assertTrue(state.await(100, TimeUnit.MILLISECONDS));
        verify(redis).del(key);
        verify(subscription).unsubscribe(TopicWatchManager.WATCH_NOTIFY_CHANNEL);
        Assert.assertTrue(manager.getWatchLockKeySet().isEmpty());
    }

    private void lockedTopic() throws Exception {
        when(consumer.fetchSubscribeMessageQueues()).thenReturn(Collections.singleton(mq("broker-a", 0)));
        when(redis.mget(any(String[].class))).thenReturn(Collections.singletonList("lock"));
    }

    private TopicWatchManager newManager(IRedis redis, ConsumerManager consumerManager) {
        TopicWatchManager result = new TopicWatchManager();
        ReflectionTestUtils.setField(result, "redis", redis);
        ReflectionTestUtils.setField(result, "consumerManager", consumerManager);
        result.setWatchTaskStarter((name, task) -> task.run());
        return result;
    }

    private ConsumerProxy consumer(String topic) {
        ConsumerProxy result = mock(ConsumerProxy.class, RETURNS_DEEP_STUBS);
        when(result.getTopic()).thenReturn(topic);
        when(result.consumer().getConsumer().getConsumerTimeoutMillisWhenSuspend()).thenReturn(100L);
        return result;
    }

    private FetchRequest requestFor(String topic) {
        FetchRequest result = new FetchRequest();
        result.setTopic(topic);
        result.setConsumer("consumer-a");
        return result;
    }

    private void prepareLockedTopic(TopicWatchManager manager, IRedis redis, ConsumerProxy consumer, String broker) throws Exception {
        when(consumer.fetchSubscribeMessageQueues()).thenReturn(Collections.singleton(mq(broker, 0)));
        when(redis.mget(any(String[].class))).thenReturn(Collections.singletonList("lock"));
    }

    private void awaitLatch(TopicWatchManager manager, String topic) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (manager.getWatchMap().get(topic) == null && System.nanoTime() < deadline) {
            Thread.yield();
        }
        Assert.assertNotNull("watch latch was not registered", manager.getWatchMap().get(topic));
    }

    private void awaitLatch(String topic) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (manager.getWatchMap().get(topic) == null && System.nanoTime() < deadline) Thread.yield();
        Assert.assertNotNull(manager.getWatchMap().get(topic));
    }

    private void awaitAndNotify(CountDownLatch start) {
        try {
            start.await(1, TimeUnit.SECONDS);
            manager.onWatchNotify("topic-a");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void awaitThreadWaiting(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (thread.getState() != Thread.State.WAITING
                && thread.getState() != Thread.State.TIMED_WAITING
                && System.nanoTime() < deadline) {
            Thread.yield();
        }
        Assert.assertTrue("waiter did not reach latch await",
                thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING);
    }

    private JedisPubSub forwardingSubscription(TopicWatchManager target) {
        return new JedisPubSub() {
            @Override
            public void onMessage(String channel, String message) {
                target.onWatchNotify(message.split(":", 2)[0]);
            }
        };
    }

    private TopicWatchResponseHeader watchResponse(Integer queueId, Long offset) {
        TopicWatchResponseHeader response = new TopicWatchResponseHeader();
        response.setQueueId(queueId);
        response.setOffset(offset);
        return response;
    }

    private MessageQueue mq(String broker, int queueId) {
        return new MessageQueue("topic-a", broker, queueId);
    }

    private MessageQueue mq(String topic, String broker, int queueId) {
        return new MessageQueue(topic, broker, queueId);
    }

    private ConsumerQueueOffset offset(MessageQueue mq, long max, long newer) {
        ConsumerQueueOffset o = new ConsumerQueueOffset(mq);
        o.setMaxOffset(max);
        o.setNewerMaxOffset(newer);
        return o;
    }

    private TopicWatchManager.WatchTask watchTask(String broker, int queueId, long offset) {
        return watchTask("topic-a", broker, queueId, offset);
    }

    private TopicWatchManager.WatchTask watchTask(String topic, String broker, int queueId, long offset) {
        TopicWatchManager.WatchTask task = new TopicWatchManager.WatchTask(
                broker, manager.buildWatchLockKey(topic, broker));
        task.addOffset(queueId, offset);
        return task;
    }

}
