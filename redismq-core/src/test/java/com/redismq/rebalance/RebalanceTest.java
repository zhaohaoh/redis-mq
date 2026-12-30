package com.redismq.rebalance;

import com.redismq.common.pojo.Client;
import com.redismq.common.pojo.Queue;
import com.redismq.queue.QueueManager;
import org.junit.After;
import org.junit.Test;

import java.lang.reflect.Field;
import java.util.*;

import static org.junit.Assert.*;

public class RebalanceTest {
    private final List<String> names = Arrays.asList("Q4", "Q2", "Q1", "Q3");

    @After
    public void clearQueues() throws Exception {
        for (String field : Arrays.asList("LOCAL_QUEUES", "LOCAL_VIRTUAL_QUEUES", "CURRENT_VIRTUAL_QUEUES")) {
            Field f = QueueManager.class.getDeclaredField(field);
            f.setAccessible(true);
            ((Map<?, ?>) f.get(null)).keySet().removeAll(names);
        }
    }

    private void register(int virtual) {
        for (String name : names) {
            Queue queue = new Queue();
            queue.setQueueName(name);
            queue.setVirtual(virtual);
            QueueManager.registerLocalQueue(queue);
        }
    }

    private void checkAssignment(int count, int virtual) {
        List<Client> clients = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Client c = new Client();
            c.setClientId("node-" + i);
            c.setQueues(names);
            clients.add(c);
        }
        Set<String> owned = new HashSet<>();
        List<Integer> totals = new ArrayList<>();
        RebalanceImpl strategy = new RebalanceImpl(new AllocateMessageQueueAveragely());
        for (Client local : clients) {
            List<Client> view = new ArrayList<>(clients);
            Collections.rotate(view, clients.indexOf(local));
            view.add(view.get(0));
            strategy.rebalance(view, local.getClientId());
            int size = 0;
            for (String name : names) {
                for (String partition : QueueManager.getCurrentVirtualQueues().get(name)) {
                    assertTrue("duplicate " + partition, owned.add(partition));
                    size++;
                }
            }
            totals.add(size);
        }
        assertEquals(virtual * names.size(), owned.size());
        assertTrue(totals.toString(), Collections.max(totals) - Collections.min(totals) <= 1);
    }

    @Test
    public void rotateRemaindersAcrossQueuesWithSameSubscribers() {
        register(2);
        checkAssignment(3, 2);
    }

    @Test
    public void uniqueOwnersAfterScaleOutAndScaleIn() {
        register(17);
        for (int n : new int[]{3, 5, 4}) {
            checkAssignment(n, 17);
        }
    }
}
