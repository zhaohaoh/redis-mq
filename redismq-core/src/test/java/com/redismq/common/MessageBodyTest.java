package com.redismq.common;

import com.redismq.common.pojo.Message;
import com.redismq.common.serializer.RedisMQStringMapper;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class MessageBodyTest {
    private String roundTrip(String text) {
        Message m = new Message();
        m.setId("test");
        m.setOffset(1L);
        m.setBody(text);
        String json = RedisMQStringMapper.toJsonStr(m);
        return (String) RedisMQStringMapper.toBean(json, Message.class).getBody();
    }

    @Test
    public void preserveWhitespaceInsideJsonValues() {
        String json = "{\"a\":\"  A  B \",\"b\":[\"a \\\" b\",\"c d\"]}";
        assertEquals(json, roundTrip(json));
        assertEquals("[\" A B \"]", roundTrip("[\n  \" A B \"\n]"));
    }

    @Test
    public void bracketedTextAndMultipleRootsAreNotJsonBodies() {
        for (String text : new String[]{"[worker busy]", "{x}", "{} {}", "[1] [2]", "plain text"}) {
            assertEquals(text, roundTrip(text));
        }
    }
}
