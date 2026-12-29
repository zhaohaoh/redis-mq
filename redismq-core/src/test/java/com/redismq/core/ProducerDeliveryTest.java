package com.redismq.core;

import com.redismq.common.config.GlobalConfig;
import com.redismq.common.config.NettyConfig;
import com.redismq.common.config.ProducerConfig;
import com.redismq.common.connection.RedisMQClientUtil;
import com.redismq.common.exception.QueueFullException;
import com.redismq.common.exception.RedisMqException;
import com.redismq.common.pojo.Message;
import com.redismq.common.pojo.MessageFuture;
import com.redismq.common.pojo.PushMessage;
import com.redismq.common.pojo.Queue;
import com.redismq.queue.QueueManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static com.redismq.common.config.GlobalConfigCache.*;
import static com.redismq.rpc.cache.RpcGlobalCache.FUTURES;
import static org.junit.Assert.*;

public class ProducerDeliveryTest {
    private static final String QUEUE = "TEST_DELIVERY";
    private final GlobalConfig global = GLOBAL_CONFIG;
    private final ProducerConfig config = PRODUCER_CONFIG;
    private final NettyConfig netty = NETTY_CONFIG;
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger notifications = new AtomicInteger();
    private final List<String> writes = new CopyOnWriteArrayList<>();
    private volatile IntFunction<Long> response = n -> 0L;
    private volatile boolean failNotification;
    private RedisMQProducer producer;

    @Before
    public void setup() {
        GLOBAL_CONFIG = new GlobalConfig();
        PRODUCER_CONFIG = new ProducerConfig();
        NETTY_CONFIG = new NettyConfig();
        PRODUCER_CONFIG.producerRetryCount = 3;
        PRODUCER_CONFIG.producerRetrySleep = 1;
        PRODUCER_CONFIG.printProducerLog = false;
        Queue queue = new Queue(QUEUE);
        queue.setVirtual(1);
        QueueManager.REDIS_QUEUES.put(QUEUE, queue);
        producer = new RedisMQProducer(new RedisMQClientUtil(null) {
            @Override
            public Long executeLua(String script, List<String> keys, Object... args) {
                if (!script.contains("zadd")) {
                    return 1L;
                }
                Long result = response.apply(attempts.incrementAndGet());
                if (result != null && result >= 0) {
                    for (int i = 4; i < args.length; i += 4) {
                        writes.add(((Message) args[i]).getBody().toString());
                    }
                }
                return result;
            }

            @Override
            public void publishPullMessage(PushMessage push) {
                notifications.incrementAndGet();
                if (failNotification) {
                    throw new IllegalStateException("notification unavailable");
                }
            }
        }, null);
        producer.init();
    }

    @After
    public void close() {
        producer.destroy();
        QueueManager.REDIS_QUEUES.remove(QUEUE);
        FUTURES.remove("expired-a");
        FUTURES.remove("expired-b");
        GLOBAL_CONFIG = global;
        PRODUCER_CONFIG = config;
        NETTY_CONFIG = netty;
    }

    @Test
    public void nullResponsesHaveTheSameBoundAndDoNotBlockTheNextSend() {
        response = n -> n <= 4 ? null : 0L;
        RedisMqException error = assertThrows(RedisMqException.class, () -> producer.sendMessage("aborted", QUEUE));
        assertEquals(3, attempts.get());
        assertFalse(error.getCause() instanceof QueueFullException);
        response = n -> 0L;
        assertTrue(producer.sendMessage("next", QUEUE));
        assertEquals(java.util.Collections.singletonList("next"), writes);
    }

    @Test
    public void queueFullAndTransientFailureRemainDistinct() {
        response = n -> -1L;
        RedisMqException full = assertThrows(RedisMqException.class, () -> producer.sendMessage("full", QUEUE));
        assertTrue(full.getCause() instanceof QueueFullException);
        assertEquals(3, attempts.get());
        response = n -> n == 4 ? null : 0L;
        assertTrue(producer.sendMessage("ok", QUEUE));
        assertEquals(5, attempts.get());
        assertEquals(1, notifications.get());
    }

    @Test
    public void expiredQueuedMessageDoesNotReachRedis() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        response = n -> {
            entered.countDown();
            try {
                assertTrue(release.await(5, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
            return 0L;
        };
        FutureTask<Boolean> first = new FutureTask<>(() -> producer.sendMessage("first", QUEUE));
        new Thread(first).start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            PRODUCER_CONFIG.sendMaxTimeout = 200L;
            RedisMqException timeout = assertThrows(RedisMqException.class, () -> producer.sendMessage("late", QUEUE));
            assertTrue(timeout.getCause() instanceof TimeoutException);
        } finally {
            PRODUCER_CONFIG.sendMaxTimeout = 5000L;
            release.countDown();
        }
        assertTrue(first.get(3, TimeUnit.SECONDS));
        assertTrue(producer.sendMessage("barrier", QUEUE));
        assertEquals(java.util.Arrays.asList("first", "barrier"), writes);
    }

    @Test
    public void notificationFailureDoesNotRepeatOrRejectStoredMessages() {
        failNotification = true;
        assertTrue(producer.sendMessage("stored", QUEUE));
        assertEquals(1, attempts.get());
        assertTrue(notifications.get() > 0);
    }

    @Test
    public void twoConsecutiveExpiryScansCompleteWaiters() throws Exception {
        for (String id : new String[]{"expired-a", "expired-b"}) {
            MessageFuture future = new MessageFuture();
            Message message = new Message();
            message.setId(id);
            message.setBody("sample");
            future.setMessage(message);
            future.setTimeout(0);
            FUTURES.put(id, future);
            TimeoutException e = assertThrows(TimeoutException.class, () -> future.get(7, TimeUnit.SECONDS));
            assertTrue(e.getMessage().contains(id));
            assertFalse(FUTURES.containsKey(id));
        }
    }
}
