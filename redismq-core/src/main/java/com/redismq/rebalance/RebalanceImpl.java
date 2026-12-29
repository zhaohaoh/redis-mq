package com.redismq.rebalance;


import com.redismq.common.pojo.Client;
import com.redismq.queue.QueueManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.CollectionUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.stream.Collectors;

import static com.redismq.queue.QueueManager.getCurrentVirtualQueues;
import static com.redismq.queue.QueueManager.putCurrentVirtualQueues;

/**
 * @Author: hzh
 * @Date: 2022/4/25 18:18
 * 队列负载均衡相关
 */
public class RebalanceImpl {
    protected static final Logger log = LoggerFactory.getLogger(RebalanceImpl.class);
    private final AllocateMessageQueueStrategy allocateMessageQueueStrategy;

    public RebalanceImpl(AllocateMessageQueueStrategy allocateMessageQueueStrategy) {
        this.allocateMessageQueueStrategy = allocateMessageQueueStrategy;
    }

    /*
        返回监听的队列
     */
    public void rebalance(List<Client> clients, String clientId) {
        List<String> allQueues = QueueManager.getLocalQueues();
        Collections.sort(allQueues);
        Map<List<String>, Integer> nextStart = new HashMap<>();
        for (String queue : allQueues) {
            if (CollectionUtils.isEmpty(clients)) {
                putCurrentVirtualQueues(queue, Collections.emptyList());
                continue;
            }
            List<String> subscribers = clients.stream()
                    .filter(c -> c.getQueues() != null && c.getQueues().contains(queue))
                    .map(Client::getClientId).distinct().sorted().collect(Collectors.toList());
            if (!subscribers.contains(clientId)) {
                putCurrentVirtualQueues(queue, Collections.emptyList());
                continue;
            }
            List<String> virtualQueues = QueueManager.getLocalVirtualQueues(queue);
            List<String> clientIds = new ArrayList<>(subscribers);
            if (allocateMessageQueueStrategy instanceof AllocateMessageQueueAveragely) {
                // 同一组订阅者看到相同的队列顺序，下一队列从本次余量之后开始分配。
                int offset = nextStart.getOrDefault(subscribers, 0);
                Collections.rotate(clientIds, -offset);
                nextStart.put(subscribers, (offset + virtualQueues.size()) % subscribers.size());
            }
            List<String> vQueues = allocateMessageQueueStrategy.allocate(clientId, virtualQueues, clientIds);
            putCurrentVirtualQueues(queue, vQueues);
        }
        String vQueues = getCurrentVirtualQueues().entrySet().stream().map(a -> a.getKey() + ":" + a.getValue()).collect(Collectors.joining("\n"));
        log.info("RebalanceImpl rebalance clientId:{} \n clients:{} \n VirtualQueues:\n{}", clientId, clients,vQueues);
    }
    
    public static void main(String[] args) {
        AllocateMessageQueueStrategy allocateMessageQueueStrategy1 = new AllocateMessageQueueAveragely();
        List<String> allocate = allocateMessageQueueStrategy1.allocate("v2", Arrays.asList("mq"),
                Arrays.asList("v1", "v2"));
        System.out.println(allocate);
    }

}
