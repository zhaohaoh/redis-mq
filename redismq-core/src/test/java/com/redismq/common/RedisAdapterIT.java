package com.redismq.common;

import com.redismq.common.connection.StringRedisTemplateAdapter;
import com.redismq.common.constant.RedisMQConstant;
import com.redismq.common.pojo.Message;
import com.redismq.common.serializer.RedisMQStringMapper;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.*;

/** 仅连接显式指定的本地测试端口，所有键使用独立命名空间。 */
public class RedisAdapterIT {
    private final String prefix = "test-" + UUID.randomUUID();
    private final String key = "{" + prefix + "}";
    private final String previous = RedisMQConstant.NAMESPACE;
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private StringRedisTemplateAdapter adapter;

    @Before
    public void connect() {
        int port = Integer.parseInt(System.getProperty("redismq.test.port"));
        RedisMQConstant.NAMESPACE = prefix;
        factory = new LettuceConnectionFactory("127.0.0.1", port);
        factory.afterPropertiesSet();
        redis = new StringRedisTemplate(factory);
        adapter = new StringRedisTemplateAdapter(redis);
    }

    @After
    public void close() {
        try {
            if (redis != null) {
                redis.delete(key);
                redis.delete(key + ":body");
                redis.delete(key + ":invalid");
                redis.delete(RedisMQConstant.getClientCollection());
            }
        } finally {
            RedisMQConstant.NAMESPACE = previous;
            if (factory != null) {
                factory.destroy();
            }
        }
    }

    @Test
    public void isolateInvalidPageWithoutLosingFollowingMessages() {
        String broken = "{\"body\":[workerbusy]}";
        redis.opsForZSet().add(key, "bad", 1);
        redis.opsForHash().put(key + ":body", "bad", broken);
        Message valid = new Message();
        valid.setId("good");
        valid.setBody("[worker busy]");
        redis.opsForZSet().add(key, "good", 2);
        redis.opsForHash().put(key + ":body", "good", RedisMQStringMapper.toJsonStr(valid));

        Map<Message, Double> messages = adapter.zrangeMessage(key, 0, 10, 0, 1);
        assertEquals(1, messages.size());
        assertEquals("[worker busy]", messages.keySet().iterator().next().getBody());
        assertEquals(broken, redis.opsForHash().get(key + ":invalid", "bad"));
        assertFalse(redis.opsForHash().hasKey(key + ":body", "bad"));
        assertEquals(Long.valueOf(1), redis.opsForZSet().size(key));
        assertNotNull(redis.opsForZSet().score(key, "good"));
    }
}
