package com.redismq.common.serializer;

import com.fasterxml.jackson.core.JsonParser;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;

public class JsonSerializerUtil {
    public static boolean isJson(String bodyStr) {
        if (StringUtils.isBlank(bodyStr)) {
            return false;
        }
        String value = bodyStr.trim();
        if (!isWrap(value, '{', '}') && !isWrap(value, '[', ']')) {
            return false;
        }
        // 只有完整的单个对象或数组才能原样写入消息，普通文本交给 Jackson 转义。
        try (JsonParser parser = RedisMQStringMapper.STRING_MAPPER.getFactory().createParser(value)) {
            parser.nextToken();
            parser.skipChildren();
            return parser.nextToken() == null;
        } catch (IOException invalidJson) {
            return false;
        }
    }
    
    public static boolean isWrap(CharSequence str, char prefixChar, char suffixChar) {
        if (str == null || str.length() < 2) {
            return false;
        }
        
        return str.charAt(0) == prefixChar && str.charAt(str.length() - 1) == suffixChar;
    }
}
