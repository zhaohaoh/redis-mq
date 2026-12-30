package com.redismq.core;

import com.google.common.collect.Lists;
import com.redismq.common.config.GlobalConfigCache;
import com.redismq.common.connection.RedisMQClientUtil;
import com.redismq.common.constant.MessageType;
import com.redismq.common.constant.ProducerAck;
import com.redismq.common.constant.RedisMQConstant;
import com.redismq.common.exception.QueueFullException;
import com.redismq.common.exception.RedisMqException;
import com.redismq.common.pojo.MergedWarpMessage;
import com.redismq.common.pojo.Message;
import com.redismq.common.pojo.MessageFuture;
import com.redismq.common.pojo.PushMessage;
import com.redismq.common.pojo.Queue;
import com.redismq.common.serializer.RedisMQStringMapper;
import com.redismq.id.MsgIDGenerator;
import com.redismq.interceptor.ProducerInterceptor;
import com.redismq.queue.QueueManager;
import com.redismq.rpc.client.RemotingClient;
import com.redismq.utils.RedisMQDataHelper;
import com.redismq.utils.SeataUtil;
import io.seata.core.context.RootContext;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.util.CollectionUtils;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static com.redismq.common.config.GlobalConfigCache.GLOBAL_CONFIG;
import static com.redismq.common.config.GlobalConfigCache.PRODUCER_CONFIG;
import static com.redismq.common.constant.GlobalConstant.SPLITE;
import static com.redismq.common.constant.GlobalConstant.V_QUEUE_SPLITE;
import static com.redismq.common.constant.MessageType.SEND_MESSAGE_FAIL;
import static com.redismq.common.constant.MessageType.SEND_MESSAGE_SUCCESS;
import static com.redismq.common.constant.RedisMQConstant.NAMESPACE;
import static com.redismq.common.constant.RedisMQConstant.PREFIX;
import static com.redismq.rpc.cache.RpcGlobalCache.FUTURES;

/**
 * @Author: hzh
 * @Date: 2022/5/19 15:46 redismq生产者
 */
public class RedisMQProducer {
    
    protected final Logger log = LoggerFactory.getLogger(RedisMQProducer.class);
    
    private final RedisMQClientUtil redisMQClientUtil;
    
    private final RemotingClient remotingClient;
    
    private List<ProducerInterceptor> producerInterceptors;
    
    private final BlockingQueue<MessageFuture> basket = new LinkedBlockingQueue<>(PRODUCER_CONFIG.getProducerBasketSize());
    
    private SeataUtil seataUtil;
    
    private final int MAX_MERGE_SEND_MILLS = GlobalConfigCache.NETTY_CONFIG.getMaxMergeSendMills();
    
    
    private final ScheduledExecutorService timerExecutor = new ScheduledThreadPoolExecutor(1);
    
    private ExecutorService mergeSendExecutorService;
    
    public List<ProducerInterceptor> getProducerInterceptors() {
        return producerInterceptors;
    }
    
    public void setProducerInterceptors(List<ProducerInterceptor> producerInterceptors) {
        this.producerInterceptors = producerInterceptors;
    }
    
    
    public RedisMQProducer(RedisMQClientUtil redisMQClientUtil, RemotingClient remotingClient) {
        this.redisMQClientUtil = redisMQClientUtil;
        if (GLOBAL_CONFIG.seataState) {
            this.seataUtil = new SeataUtil();
        }
        this.remotingClient = remotingClient;
    }
    
    /**
     * 初始化
     */
    @PostConstruct
    public void init() {
        mergeSendExecutorService = new ThreadPoolExecutor(1, 1, 60, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(1000));
        mergeSendExecutorService.submit(new MergedSendRunnable());
        
        // 清理超时任务
        timerExecutor.scheduleAtFixedRate(() -> {
            for (Map.Entry<String, MessageFuture> entry : FUTURES.entrySet()) {
                MessageFuture future = entry.getValue();
                String id = entry.getKey();
                if (future.isTimeout() && FUTURES.remove(id, future)) {
                    future.setResultMessage(new TimeoutException("RedisMQ send timeout, msgId=" + id));
                }
            }
        }, 5000, 5000, TimeUnit.MILLISECONDS);
    }
    
    @PreDestroy
    public void destroy() {
        timerExecutor.shutdown();
        mergeSendExecutorService.shutdown();
    }
    
    
    /**
     * 队列消息
     */
    public boolean sendMessage(Object obj, String queue, String key) {
        return sendMessage(obj, queue, "", key);
    }
    
    /**
     * 队列消息
     */
    public boolean sendMessage(Object obj, String queue) {
        return sendMessage(obj, queue, "", "");
    }
    
    /**
     * 队列消息
     */
    public boolean sendMessage(Object obj, String queue, String tag, String key) {
        Message message = new Message();
        message.setQueue(queue);
        message.setBody(obj);
        if (tag != null) {
            message.setTag(tag);
        }
        if (key != null) {
            message.setKey(key);
        }
        return sendMessage(message);
    }
    
    public boolean sendMessage(Message message) {
        Queue queue = hasQueue(message.getQueue());
        return sendSingleMessage(queue, message, null);
    }
    
    public boolean sendDelayMessage(Message message, Long delayTime) {
        Queue queue = hasDelayQueue(message.getQueue());
        long executorTime = System.currentTimeMillis() + (delayTime);
        return sendSingleMessage(queue, message, executorTime);
    }
    
    public boolean sendTimingMessage(Message message, Long executorTime) {
        Queue queue = hasDelayQueue(message.getQueue());
        return sendSingleMessage(queue, message, executorTime);
    }
    
 
    /**
     * 延迟消息
     */
    public boolean sendDelayMessage(Object obj, String queueName, String tag, String key, Long delayTime) {
        Message message = new Message();
        message.setQueue(queueName);
        message.setBody(obj);
        message.setTag(tag);
        message.setKey(key);
        return sendDelayMessage(message, delayTime);
    }
    
    /**
     * 发送定时消息
     */
    public boolean sendTimingMessage(Object obj, String queueName, String tag, String key, Long executorTime) {
        Message message = new Message();
        message.setQueue(queueName);
        message.setBody(obj);
        message.setTag(tag);
        message.setKey(key);
        return sendTimingMessage(message, executorTime);
    }
    
    /**
     * 单信息
     *
     * @param queue        队列
     * @param message      消息
     * @param executorTime 执行时间
     * @return boolean
     */
    public boolean sendSingleMessage(Queue queue, Message message, Long executorTime) {
        Boolean sendAfterCommit = RedisMQDataHelper.get();
        Long increment = increment(queue);
        if (executorTime == null) {
            executorTime = increment;
        }
        
        if (StringUtils.isBlank(message.getVirtualQueueName())) {
            long num;
            if (StringUtils.isNotBlank(message.getKey())) {
                int fnvHash = fnvHash(message.getKey());
                num = fnvHash % queue.getVirtual();
            } else {
                num = increment % queue.getVirtual();
            }
            String virtualQueue = queue.getQueueName() + V_QUEUE_SPLITE + num;
            message.setVirtualQueueName(virtualQueue);
        }
        message.setOffset(increment);
        message.setExecuteTime(executorTime);
        
        if (sendAfterCommit != null ? sendAfterCommit : GLOBAL_CONFIG.sendAfterCommit) {
            if (TransactionSynchronizationManager.isActualTransactionActive()) {
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void afterCommit() {
                        sendOffMessage(message);
                        
                    }
                });
            } else if (GLOBAL_CONFIG.seataState && RootContext.inGlobalTransaction()) {
                seataUtil.registerHook(() -> {
                    sendOffMessage(message);
                    
                });
            } else {
                return  this.sendOffMessage(message);
            }
        } else {
            return  this.sendOffMessage(message);
        }
        
        return true;
    }
    
    /**
     * 做发送消息
     *
     * @return boolean
     */
    private boolean sendOffMessage(Message message) {
        String id = MsgIDGenerator.generateIdStr();
        message.setId(id);
        MessageFuture future = new MessageFuture();
        future.setMessage(message);
        future.setTimeout(PRODUCER_CONFIG.getSendMaxTimeout());
        FUTURES.put(id, future);
        try {
            // 入队和等待回执共用同一个截止时间。
            if (!basket.offer(future, future.remainingNanos(), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("RedisMQ producer basket full");
            }
            Object result = future.get(future.remainingNanos(), TimeUnit.NANOSECONDS);
            if (Boolean.TRUE.equals(result)) {
                return true;
            }
            throw new RedisMqException("Unexpected send result: " + result);
        } catch (InterruptedException | TimeoutException e) {
            boolean cancelled = future.cancelBeforeSend();
            if (cancelled) {
                basket.remove(future);
            }
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String state = cancelled ? "cancelled before dispatch" : "delivery unknown";
            throw new RedisMqException("RedisMQ send " + state + ", msgId=" + id, e);
        } catch (ExecutionException | RuntimeException e) {
            throw new RedisMqException("RedisMQ send failed, msgId=" + id, e);
        } finally {
            FUTURES.remove(id, future);
        }
    }

    /**
     * 真实发送消息核心方法
     */
    private void doSend(MergedWarpMessage mergedWarpMessage) {
        //发送前操作
        List<Message> messages = mergedWarpMessage.getMessages();
        beforeSend(messages);
        
      
        try {
            // 如果是异步确认
            if (PRODUCER_CONFIG.getProductAck().equals(ProducerAck.ASYNC)) {
                for (Message message : messages) {
                    if (remotingClient != null) {
                        remotingClient.sendAsync(message, MessageType.CREATE_MESSAGE);
                    }
                }
            } else {
                //同步确认
                if (remotingClient != null) {
                    remotingClient.sendBatchSync(messages, MessageType.CREATE_MESSAGE);
                }
            }
        }catch (Exception e){
            if (PRODUCER_CONFIG.ignoreRpcError){
                log.error("remotingClient ignoreRpcError sendBatchSync ig error: ", e);
            }else {
                throw e;
            }
        }
        doSendMessage(mergedWarpMessage);
    }
    
    //底层发送redis消息
    private boolean doSendMessage(MergedWarpMessage mergedWarpMessage) {
        List<Message> messages = mergedWarpMessage.getMessages();
        
        PushMessage pushMessage = mergedWarpMessage.getPushMessage();
        Queue queue = QueueManager.getQueueByVirtual(pushMessage.getQueue());
        Integer queueMaxSize = queue.getQueueMaxSize();
        String lua = "local messageZset = KEYS[1];\n" + "local messageBodyHashKey = KEYS[2];\n"
                + "local queueSize = ARGV[1];\n" + "local size = redis.call('zcard', messageZset);\n"
                + "if size and tonumber(size) >= tonumber(queueSize) then\n" + "return -1;\n" + "end\n"
                + "for i=2, #ARGV, 4 do\n" + "    redis.call('zadd', messageZset, ARGV[i],ARGV[i+1]);\n"
                + "    redis.call(\"hset\", messageBodyHashKey, ARGV[i+2],ARGV[i+3] )\n" + "end\n" + "return size;";
        pushMessage.setQueue(RedisMQConstant.getVQueueNameByVQueue(pushMessage.getQueue()));
        List<String> list = new ArrayList<>();
        //消息详情key名字
        list.add(pushMessage.getQueue());
        list.add(pushMessage.getQueue() + ":body");
        Long size = null;
        
        //第一个参数是发布订阅的消息
        List<Object> paramsList = new ArrayList<>();
        //队列最大值
        paramsList.add(queueMaxSize);
        for (Message param : messages) {
            //过期时间
            paramsList.add(param.getExecuteTime());
            //消息
            paramsList.add(param.getId());
            paramsList.add(param.getId());
            paramsList.add(param);
        }
        Object[] objects = paramsList.toArray();
        
        int limit = Math.max(1, PRODUCER_CONFIG.producerRetryCount);
        for (int attempt = 1; attempt <= limit; attempt++) {
            size = redisMQClientUtil.executeLua(lua, list, objects);
            if (size != null && size >= 0) {
                if (PRODUCER_CONFIG.printProducerLog) {
                    log.info("RedisMQ sendMessage success message:{}", RedisMQStringMapper.toJsonStr(paramsList));
                }
                // 消息已落入 Redis，通知失败不能让调用方误以为需要重发消息。
                try {
                    redisMQClientUtil.publishPullMessage(pushMessage);
                } catch (RuntimeException e) {
                    log.error("RedisMQ stored messages but failed to notify queue={}", pushMessage.getQueue(), e);
                }
                break;
            }
            if (attempt == limit) {
                break;
            }
            log.warn("RedisMQ sendMessage retry queue={} result={} attempt={}/{}",
                    pushMessage.getQueue(), size, attempt, limit);
            try {
                Thread.sleep(PRODUCER_CONFIG.producerRetrySleep);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RedisMqException("RedisMQ retry interrupted", e);
            }
        }
        boolean success = size != null && size >= 0;

        // 如果是异步确认
        if (PRODUCER_CONFIG.getProductAck().equals(ProducerAck.ASYNC)) {
            for (Message message : messages) {
                if (remotingClient != null) {
                    try {
                    String messageId = message.getId();
                    remotingClient.sendAsync(messageId, success ? SEND_MESSAGE_SUCCESS : SEND_MESSAGE_FAIL);
                    } catch (Exception exx) {
                        boolean ignoreRpcError = PRODUCER_CONFIG.ignoreRpcError;
                        if (ignoreRpcError) {
                            log.error("remotingClient ignoreRpcError sendBatchSync ig error: ", exx);
                        } else {
                            throw exx;
                        }
                    }
                }
            }
        } else {
            //同步确认
            if (remotingClient != null) {
                List<String> msgIds = messages.stream().map(Message::getId).collect(Collectors.toList());
                try {
                    remotingClient.sendBatchSync(msgIds, success ? SEND_MESSAGE_SUCCESS : SEND_MESSAGE_FAIL);
                } catch (Exception exx) {
                    boolean ignoreRpcError = PRODUCER_CONFIG.ignoreRpcError;
                    if (ignoreRpcError) {
                        log.error("remotingClient ignoreRpcError sendBatchSync ig error: ", exx);
                    } else {
                        throw exx;
                    }
                }
            }
        }
        
        if (success) {
            setResults(messages, true);
            afterSend(messages);
        } else {
            RuntimeException failure = size == null
                    ? new RedisMqException("RedisMQ Lua returned null, delivery unknown")
                    : new QueueFullException("RedisMQ Producer Queue Full");
            log.error("RedisMQ send failed queue={} attempts={} reason={}", pushMessage.getQueue(), limit, failure.getMessage());
            setResults(messages, failure);
            onFail(messages, failure);
        }
        
        return success;
    }
    
    /**
     * 设置发送结果
     *
     * @param messages 信息
     */
    private void setResults(List<Message> messages, Object result) {
        for (Message message : messages) {
            MessageFuture messageFuture = FUTURES.remove(message.getId());
            if (messageFuture != null) {
                messageFuture.setResultMessage(result);
            }
        }
    }
    
    private Long increment(Queue queue) {
        String queueOffset = PREFIX + NAMESPACE + SPLITE + "offset" + SPLITE + queue.getQueueName();
        String lua = "local count = redis.call('incrBy',KEYS[1],1) " + "if tonumber(count) >= tonumber(ARGV[1]) then "
                + "redis.call('set',KEYS[1],0) " + "count = redis.call('incrBy',KEYS[1],1)" + "end " + "return count;";
        Long num = redisMQClientUtil.executeLua(lua, Lists.newArrayList(queueOffset), System.currentTimeMillis());
        return num;
    }
    
    /**
     * 发送成功后
     *
     * @param message 消息
     */
    private void afterSend(List<Message> message) {
        if (!CollectionUtils.isEmpty(producerInterceptors)) {
            try {
                for (ProducerInterceptor interceptor : producerInterceptors) {
                    interceptor.afterSend(message);
                }
            } catch (Exception exception) {
                log.error("RedisMQ afterSend Exception:", exception);
            }
        }
    }
    
    /**
     * 监听失败
     *
     * @param message 消息
     * @param e       e
     */
    private void onFail(List<Message> message, Exception e) {
        if (!CollectionUtils.isEmpty(producerInterceptors)) {
            try {
                for (ProducerInterceptor interceptor : producerInterceptors) {
                    interceptor.onFail(message, e);
                }
            } catch (Exception exception) {
                log.error("RedisMQ onFail interceptor invoke Exception:", exception);
            }
        }
    }
    
    /**
     * 在发送之前
     *
     * @param message 消息
     */
    private void beforeSend(List<Message> message) {
        if (!CollectionUtils.isEmpty(producerInterceptors)) {
            try {
                for (ProducerInterceptor interceptor : producerInterceptors) {
                    interceptor.beforeSend(message);
                }
            } catch (Exception e) {
                log.error("RedisMQ beforeSend Exception:", e);
            }
        }
    }
    
    /*
     * redis的发布订阅  直接传递实际数据即可
     */
    public void publish(String topic, Object obj) {
        redisMQClientUtil.publish(topic, obj);
    }
    
    
    /**
     * 校验队列是否存在
     *
     * @param simpleQueueName
     * @return {@link Queue}
     */
    private Queue hasQueue(String simpleQueueName) {
        Queue queue = QueueManager.getQueue(simpleQueueName);
        if (queue == null) {
            throw new RedisMqException("Redismq Can't find queue");
        }
        if (queue.isDelayState()) {
            throw new RedisMqException("Redismq Queue type mismatch");
        }
        return queue;
    }
    
    /**
     * 校验延迟队列
     *
     * @param simpleQueueName
     * @return {@link Queue}
     */
    private Queue hasDelayQueue(String simpleQueueName) {
        Queue queue = QueueManager.getQueue(simpleQueueName);
        if (queue == null) {
            throw new RedisMqException("Redismq Can't find queue");
        }
        if (!queue.isDelayState()) {
            throw new RedisMqException("Redismq DelayQueue type mismatch");
        }
        return queue;
    }
    
    /**
     * 试着取消消息
     */
    public Boolean tryCancel(String queueName, String msgId) {
        if (StringUtils.isBlank(queueName)) {
            throw new RedisMqException("tryCancel Virtual Queue is empty");
        }
        Boolean aBoolean = redisMQClientUtil.removeMessage(queueName, msgId);
        return aBoolean;
    }
    
    
    private class MergedSendRunnable implements Runnable {
        
        @Override
        public void run() {
            while (!mergeSendExecutorService.isShutdown() || !basket.isEmpty()) {
                MessageFuture next;
                try {
                    next = basket.poll(Math.max(1, MAX_MERGE_SEND_MILLS), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (next == null) {
                    continue;
                }
                Map<String, MergedWarpMessage> map = new HashMap<>();
                do {
                    Message msg = next.getMessage();
                    MergedWarpMessage mergedWarpMessage = map
                            .computeIfAbsent(msg.getVirtualQueueName(), a -> new MergedWarpMessage());
                    List<Message> messages = mergedWarpMessage.getMessages();
                    messages.add(msg);
                    //超过指定数量直接发送
                    if (messages.size() >= PRODUCER_CONFIG.producerMaxBatchSize) {
                        break;
                    }
                } while ((next = basket.poll()) != null);
                map.forEach((queue, mergeMsg) -> {
                    try {
                        // 同一轮中其他队列可能耗时很久，实际派发前再逐条确认。
                        mergeMsg.getMessages().removeIf(msg -> {
                            MessageFuture future = FUTURES.get(msg.getId());
                            return future == null || !future.tryStartSend();
                        });
                        if (mergeMsg.getMessages().isEmpty()) {
                            return;
                        }
                        PushMessage pushMessage = new PushMessage();
                        pushMessage.setQueue(queue);
                        pushMessage.setTimestamp(0L);
                        //订阅推送设置最早执行的时间
                        mergeMsg.getMessages().stream().map(Message::getExecuteTime).min(Long::compareTo)
                                .ifPresent(pushMessage::setTimestamp);
                        mergeMsg.setPushMessage(pushMessage);
                        //拆分队列发送
                        doSend(mergeMsg);
                    } catch (Throwable e) {
                        log.error("mergeSend call failed: {}", e.getMessage(), e);
                        for (Message message : mergeMsg.getMessages()) {
                            String id = message.getId();
                            MessageFuture messageFuture = FUTURES.remove(id);
                            if (messageFuture != null) {
                                messageFuture.setResultMessage(
                                        new RedisMqException(String.format("%s mergedSend error", id), e));
                            }
                        }
                    }
                });
            }
        }
    }
    
    
    public static int fnvHash(String data) {
        final int p = 16777619;
        int hash = (int) 2166136261L;
        for (int i = 0; i < data.length(); i++) {
            hash = (hash ^ data.charAt(i)) * p;
        }
        hash += hash << 13;
        hash ^= hash >> 7;
        hash += hash << 3;
        hash ^= hash >> 17;
        hash += hash << 5;
        return Math.abs(hash);
    }
    
    
}
