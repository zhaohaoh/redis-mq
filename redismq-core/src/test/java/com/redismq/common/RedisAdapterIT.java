package com.redismq.common;

import com.redismq.common.config.GlobalConfig;
import com.redismq.common.config.GlobalConfigCache;
import com.redismq.common.connection.RedisMQClientUtil;
import com.redismq.common.connection.StringRedisTemplateAdapter;
import com.redismq.common.constant.RedisMQConstant;
import com.redismq.common.pojo.Client;
import com.redismq.common.pojo.Message;
import com.redismq.core.RedisListenerContainerManager;
import com.redismq.core.RedisMqClient;
import com.redismq.id.WorkIdGenerator;
import com.redismq.common.serializer.RedisMQStringMapper;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.junit.Assert.*;

/** 仅连接显式指定的本地测试端口，所有键使用独立命名空间。 */
public class RedisAdapterIT {
    private final String prefix = "test-" + UUID.randomUUID();
    private final String key = "{" + prefix + "}";
    private final GlobalConfig previousConfig = GlobalConfigCache.GLOBAL_CONFIG;
    private final String previous = RedisMQConstant.NAMESPACE;
    private LettuceConnectionFactory factory;
    private StringRedisTemplate redis;
    private StringRedisTemplateAdapter adapter;

    @Before
    public void connect() {
        int port = Integer.parseInt(System.getProperty("redismq.test.port"));
        GlobalConfigCache.GLOBAL_CONFIG = new GlobalConfig();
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
            GlobalConfigCache.GLOBAL_CONFIG = previousConfig;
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

    @Test
    public void unregisterOnlyTheDepartingClientAndRejectLateHeartbeat() {
        RedisMQClientUtil store = new RedisMQClientUtil(adapter) {
            @Override
            public void registerClient(Client client) {
                client.setQueues(Collections.singletonList("Q"));
                super.registerClient(client);
            }
        };
        Client peer = new Client();
        peer.setClientId("peer");
        peer.setWorkId(2);
        peer.setQueues(Collections.singletonList("Q"));
        store.registerClient(peer);
        WorkIdGenerator ids = new WorkIdGenerator(adapter, 8) {
            @Override
            public Integer getSnowId() {
                return 1;
            }
        };
        RedisMqClient local = new RedisMqClient(store, new RedisListenerContainerManager(), null, "test", ids);
        local.registerClient();
        assertEquals(2, store.getClients().size());
        local.destory();
        assertEquals(Collections.singletonList(peer), store.getClients());
        local.registerClient();
        assertEquals(Collections.singletonList(peer), store.getClients());
    }
}
