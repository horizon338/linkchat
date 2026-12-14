package com.linkchat.common.redis;

public final class RedisKeys {

    public static final String STATUS_DIRTY = "status:dirty";

    private RedisKeys() {
    }

    public static String convSeq(long conversationId) {
        return "conv:" + conversationId + ":seq";
    }

    public static String convLastSeq(long conversationId) {
        return "conv:" + conversationId + ":last_seq";
    }

    public static String convMessages(long conversationId) {
        return "conv:" + conversationId + ":msgs";
    }

    public static String convMembers(long conversationId) {
        return "conv:" + conversationId + ":members";
    }

    public static String convRateBucket(long conversationId, long bucket) {
        return "stats:conv:" + conversationId + ":msgs:" + bucket;
    }

    public static String readSeq(long conversationId, long userId) {
        return "read:" + conversationId + ":" + userId;
    }

    public static String statusHash(long conversationId) {
        return "status:conv:" + conversationId;
    }

    public static String dedupAck(long userId, String clientMsgId) {
        return "dedup:ack:" + userId + ":" + clientMsgId;
    }
}
