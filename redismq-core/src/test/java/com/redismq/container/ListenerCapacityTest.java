package com.redismq.container;

import com.redismq.common.config.GlobalConfig;
import com.redismq.common.config.GlobalConfigCache;
import com.redismq.common.connection.RedisMQClientUtil;
import com.redismq.common.constant.AckMode;
import com.redismq.common.constant.GlobalConstant;
import com.redismq.common.constant.RedisMQConstant;
import com.redismq.common.pojo.Message;
import com.redismq.common.pojo.Queue;
import com.redismq.core.RedisListenerEndpoint;
import com.redismq.queue.QueueManager;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class ListenerCapacityTest {
    private final GlobalConfig previous = GlobalConfigCache.GLOBAL_CONFIG;
    private final CountDownLatch started = new CountDownLatch(2);
    private final CountDownLatch slow = new CountDownLatch(1);
    private final CountDownLatch fast = new CountDownLatch(1);

    @Before
    public void configure() {
        GlobalConfigCache.GLOBAL_CONFIG = new GlobalConfig();
        GlobalConfigCache.GLOBAL_CONFIG.taskTimeout = 50L;
        GlobalConfigCache.GLOBAL_CONFIG.virtualLockWatchDogTime = 1;
    }

    @After
    public void restore() {
        GlobalConfigCache.GLOBAL_CONFIG = previous;
    }

    private RedisMQListenerContainer listener(String name, RedisMQClientUtil client, String ackMode) {
        Queue queue = new Queue(name);
        queue.setConcurrency(2);
        queue.setMaxConcurrency(2);
        queue.setRetryMax(1);
        queue.setRetryInterval(1);
        queue.setAckMode(ackMode);
        return new RedisMQListenerContainer(client, queue, Collections.emptyList());
    }

    public void consume(String body) throws InterruptedException {
        started.countDown();
        ("slow".equals(body) ? slow : fast).await();
    }

    private Message message(String id) {
        Message m = new Message();
        m.setId(id);
        m.setBody(id);
        m.setTag("");
        m.setOffset(1L);
        return m;
    }

    @Test
    public void timedOutWorkStillOccupiesItsSlot() throws Exception {
        checkPull(AckMode.AUTO);
    }

    @Test
    public void manualAckMustWaitForTheEntireBatch() throws Exception {
        checkPull(AckMode.MAUAL);
    }

    private void checkPull(String ackMode) throws Exception {
        CountDownLatch next = new CountDownLatch(1);
        class Store extends RedisMQClientUtil {
            boolean first = true;
            int nextSize;
            Store() { super(null); }

            @Override
            public List<Message> pullMessage(String queue, long min, long time, int start, int size) {
                if (first) {
                    first = false;
                    return Arrays.asList(message("slow"), message("fast"));
                }
                nextSize = size;
                next.countDown();
                return Collections.emptyList();
            }

            @Override
            public Boolean removeMessage(String queue, String id) {
                return true;
            }
        }
        Store store = new Store();
        RedisMQListenerContainer container = listener("Q", store, ackMode);
        RedisListenerEndpoint endpoint = new RedisListenerEndpoint();
        endpoint.setBean(this);
        endpoint.setMethod(getClass().getMethod("consume", String.class));
        container.setRedisListenerEndpointMap(Collections.singletonMap("Q" + GlobalConstant.SPLITE, endpoint));
        FutureTask<Set<Long>> pull = new FutureTask<>(() -> container.pull("Q$0"));
        new Thread(pull).start();
        try {
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertFalse(next.await(300, TimeUnit.MILLISECONDS));
            fast.countDown();
            if (AckMode.MAUAL.equals(ackMode)) {
                assertFalse(next.await(200, TimeUnit.MILLISECONDS));
                slow.countDown();
            }
            assertTrue(next.await(2, TimeUnit.SECONDS));
            assertEquals(AckMode.AUTO.equals(ackMode) ? 1 : 2, store.nextSize);
            pull.get(2, TimeUnit.SECONDS);
            if (AckMode.AUTO.equals(ackMode)) {
                // 拉空后由下一次通知重新进入 pull，慢任务仍在执行。
                store.nextSize = -1;
                container.pull("Q$0");
                assertEquals(1, store.nextSize);
            }
        } finally {
            fast.countDown();
            slow.countDown();
            container.stop();
        }
    }

    @Test
    public void renewOnlyActivePartitionsBelongingToTheContainer() throws Exception {
        CountDownLatch both = new CountDownLatch(2);
        class Watchdog extends RedisMQClientUtil {
            final Set<String> renewed = ConcurrentHashMap.newKeySet();
            Watchdog() { super(null); }

            @Override
            public Long executeLua(String lua, List<String> keys, Object... args) {
                if (renewed.add(keys.get(0)) && renewed.size() == 1) {
                    both.countDown();
                }
                return 1L;
            }
        }
        Watchdog a = new Watchdog();
        Watchdog b = new Watchdog();
        QueueManager.putCurrentVirtualQueues("A", Arrays.asList("A$0", "A$1"));
        QueueManager.putCurrentVirtualQueues("B", Collections.singletonList("B$0"));
        QueueManager.INVOKE_VIRTUAL_QUEUES.addAll(Arrays.asList("A$0", "B$0"));
        RedisMQListenerContainer first = listener("A", a, AckMode.AUTO);
        RedisMQListenerContainer second = listener("B", b, AckMode.AUTO);
        try {
            assertTrue(both.await(4, TimeUnit.SECONDS));
            assertEquals(Collections.singleton(RedisMQConstant.getVirtualQueueLock("A$0")), a.renewed);
            assertEquals(Collections.singleton(RedisMQConstant.getVirtualQueueLock("B$0")), b.renewed);
        } finally {
            first.stop();
            second.stop();
            QueueManager.getCurrentVirtualQueues().remove("A");
            QueueManager.getCurrentVirtualQueues().remove("B");
            QueueManager.INVOKE_VIRTUAL_QUEUES.removeAll(Arrays.asList("A$0", "B$0"));
        }
    }
}
