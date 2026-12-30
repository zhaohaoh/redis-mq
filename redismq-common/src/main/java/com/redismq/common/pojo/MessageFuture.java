package com.redismq.common.pojo;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 */
public class MessageFuture {
    private Message message;
    private long timeout;
    private final long start = System.nanoTime();
    private final AtomicBoolean pending = new AtomicBoolean(true);
    private transient CompletableFuture<Object> origin = new CompletableFuture<>();

    /**
     * Is timeout boolean.
     *
     * @return the boolean
     */
    public boolean isTimeout() {
        return remainingNanos() <= 0;
    }

    public long remainingNanos() {
        return TimeUnit.MILLISECONDS.toNanos(timeout) - (System.nanoTime() - start);
    }

    // 发送线程与等待方只能有一方取得尚未发出的消息。
    public boolean tryStartSend() {
        return !isTimeout() && pending.compareAndSet(true, false);
    }

    public boolean cancelBeforeSend() {
        return pending.compareAndSet(true, false);
    }

    /**
     * Get object.
     *
     * @param timeout the timeout
     * @param unit    the unit
     * @return the object
     * @throws TimeoutException the timeout exception
     * @throws InterruptedException the interrupted exception
     */
    public Object get(long timeout, TimeUnit unit) throws TimeoutException, InterruptedException, ExecutionException {
        Object result = null;
        try {
            result = origin.get(timeout, unit);
            if (result instanceof TimeoutException) {
                throw (TimeoutException)result;
            }
        } catch (ExecutionException e) {
            throw new ExecutionException("Should not get results in a multi-threaded environment", e);
        } catch (TimeoutException e) {
            throw new TimeoutException(String.format("%s ,cost: %d ms", e.getMessage(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)));
        }

        if (result instanceof RuntimeException) {
            throw (RuntimeException)result;
        } else if (result instanceof Throwable) {
            throw new RuntimeException((Throwable)result);
        }

        return result;
    }

    /**
     * Sets result message.
     *
     * @param obj the obj
     */
    public void setResultMessage(Object obj) {
        origin.complete(obj);
    }

    /**
     * Gets request message.
     *
     * @return the request message
     */
    public Message getMessage() {
        return message;
    }

    /**
     * Sets request message.
     *
     * @param message the request message
     */
    public void setMessage(Message message) {
        this.message = message;
    }

    /**
     * Gets timeout.
     *
     * @return the timeout
     */
    public long getTimeout() {
        return timeout;
    }

    /**
     * Sets timeout.
     *
     * @param timeout the timeout
     */
    public void setTimeout(long timeout) {
        this.timeout = timeout;
    }
}
