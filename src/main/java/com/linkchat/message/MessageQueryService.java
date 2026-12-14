package com.linkchat.message;

import com.linkchat.conversation.ConversationService;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.message.dto.SyncConversationVO;
import com.linkchat.message.dto.SyncRequest;
import com.linkchat.read.ReadStateStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * Pull path used after a NOTIFY, on reconnect sync, and by read endpoints.
 * Cache first; on a gap or miss, fall back to MySQL and warm the cache.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageQueryService {

    private final ConversationService conversationService;
    private final MessageCacheService messageCacheService;
    private final MessageMapper messageMapper;
    private final MessageAssembler messageAssembler;
    private final ReadStateStore readStateStore;

    public List<MessageVO> fetch(long userId, long conversationId, long afterSeq, int limit) {
        conversationService.assertMember(conversationId, userId);
        int safeLimit = Math.max(1, Math.min(limit, 200));
        long latest = messageCacheService.getLastSeq(conversationId);
        if (afterSeq >= latest) {
            return List.of();
        }
        long expected = Math.min(safeLimit, latest - afterSeq);
        List<MessageVO> cached = messageCacheService.range(conversationId, afterSeq, safeLimit);
        if (cached.size() >= expected) {
            return cached;
        }

        List<Message> rows = messageMapper.selectAfter(conversationId, afterSeq, safeLimit);
        List<MessageVO> result = new ArrayList<>(rows.size());
        for (Message row : rows) {
            MessageVO vo = messageAssembler.fromEntity(row);
            result.add(vo);
            try {
                messageCacheService.cacheMessage(vo);
            } catch (Exception e) {
                log.debug("cache warm failed msg={}", vo.getId());
            }
        }
        return result;
    }

    public List<SyncConversationVO> sync(long userId, List<SyncRequest.Cursor> cursors) {
        List<SyncConversationVO> result = new ArrayList<>(cursors.size());
        for (SyncRequest.Cursor cursor : cursors) {
            long conversationId = cursor.getConversationId();
            conversationService.assertMember(conversationId, userId);
            long latest = messageCacheService.getLastSeq(conversationId);
            List<MessageVO> messages = fetch(userId, conversationId, cursor.getLastSeq(), 100);
            long readSeq = readStateStore.getReadSeq(conversationId, userId);
            result.add(new SyncConversationVO(conversationId, latest, readSeq,
                    Math.max(0L, latest - readSeq), messages));
        }
        return result;
    }
}
