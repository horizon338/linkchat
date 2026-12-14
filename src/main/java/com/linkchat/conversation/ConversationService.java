package com.linkchat.conversation;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.linkchat.common.api.ApiException;
import com.linkchat.common.redis.RedisKeys;
import com.linkchat.common.util.TimeUtils;
import com.linkchat.conversation.dto.ConversationVO;
import com.linkchat.conversation.dto.MemberVO;
import com.linkchat.message.Message;
import com.linkchat.message.MessageAssembler;
import com.linkchat.message.MessageCacheService;
import com.linkchat.message.MessageMapper;
import com.linkchat.message.dto.MessageVO;
import com.linkchat.read.ReadStateStore;
import com.linkchat.user.User;
import com.linkchat.user.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class ConversationService {

    private final ConversationMapper conversationMapper;
    private final ConversationMemberMapper memberMapper;
    private final UserService userService;
    private final MessageCacheService messageCacheService;
    private final MessageMapper messageMapper;
    private final MessageAssembler messageAssembler;
    private final ReadStateStore readStateStore;
    private final StringRedisTemplate redis;
    private final JdbcTemplate jdbc;

    @Transactional(rollbackFor = Exception.class)
    public ConversationVO createSingle(long userId, long peerId) {
        if (userId == peerId) {
            throw ApiException.badRequest("cannot create a single chat with yourself");
        }
        userService.requireById(peerId);
        long min = Math.min(userId, peerId);
        long max = Math.max(userId, peerId);
        String bizKey = "s:" + min + ":" + max;
        Conversation conversation = conversationMapper.selectOne(
                new LambdaQueryWrapper<Conversation>().eq(Conversation::getBizKey, bizKey));
        if (conversation == null) {
            Conversation candidate = new Conversation();
            candidate.setType(Conversation.TYPE_SINGLE);
            candidate.setOwnerId(userId);
            candidate.setBizKey(bizKey);
            candidate.setLastSeq(0L);
            candidate.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
            candidate.setUpdatedAt(LocalDateTime.now(ZoneOffset.UTC));
            try {
                conversationMapper.insert(candidate);
                conversation = candidate;
            } catch (DuplicateKeyException e) {
                conversation = conversationMapper.selectOne(
                        new LambdaQueryWrapper<Conversation>().eq(Conversation::getBizKey, bizKey));
            }
            addMember(conversation.getId(), userId, 0);
            addMember(conversation.getId(), peerId, 0);
            redis.delete(RedisKeys.convMembers(conversation.getId()));
        }
        conversation = conversationMapper.selectById(conversation.getId());
        return toVO(conversation, userId);
    }

    @Transactional(rollbackFor = Exception.class)
    public ConversationVO createGroup(long ownerId, String name, List<Long> requestedMembers) {
        String groupName = name == null ? "" : name.trim();
        if (groupName.isEmpty()) {
            throw ApiException.badRequest("group name is required");
        }
        Set<Long> members = new LinkedHashSet<>();
        members.add(ownerId);
        if (requestedMembers != null) {
            for (Long memberId : requestedMembers) {
                if (memberId != null) {
                    members.add(memberId);
                }
            }
        }
        for (Long memberId : members) {
            userService.requireById(memberId);
        }

        Conversation conversation = new Conversation();
        conversation.setType(Conversation.TYPE_GROUP);
        conversation.setName(groupName);
        conversation.setOwnerId(ownerId);
        conversation.setLastSeq(0L);
        conversation.setCreatedAt(LocalDateTime.now(ZoneOffset.UTC));
        conversation.setUpdatedAt(LocalDateTime.now(ZoneOffset.UTC));
        conversationMapper.insert(conversation);

        for (Long memberId : members) {
            addMember(conversation.getId(), memberId, memberId.equals(ownerId) ? 1 : 0);
        }
        redis.delete(RedisKeys.convMembers(conversation.getId()));
        return toVO(conversationMapper.selectById(conversation.getId()), ownerId);
    }

    public Optional<Conversation> findGroup(long ownerId, String name) {
        List<Conversation> list = conversationMapper.selectList(new LambdaQueryWrapper<Conversation>()
                .eq(Conversation::getType, Conversation.TYPE_GROUP)
                .eq(Conversation::getOwnerId, ownerId)
                .eq(Conversation::getName, name)
                .last("LIMIT 1"));
        return list.stream().findFirst();
    }

    public List<ConversationVO> list(long userId) {
        List<Conversation> conversations = conversationMapper.selectByUser(userId);
        List<ConversationVO> result = new ArrayList<>(conversations.size());
        for (Conversation conversation : conversations) {
            result.add(toVO(conversation, userId));
        }
        return result;
    }

    public List<MemberVO> members(long conversationId, long viewerId) {
        assertMember(conversationId, viewerId);
        return memberMapper.selectMembers(conversationId);
    }

    public Set<Long> memberIds(long conversationId) {
        String key = RedisKeys.convMembers(conversationId);
        Set<String> cached = redis.opsForSet().members(key);
        if (cached != null && !cached.isEmpty()) {
            return cached.stream().map(Long::parseLong).collect(Collectors.toSet());
        }
        List<Long> ids = memberMapper.selectUserIds(conversationId);
        if (ids.isEmpty()) {
            throw ApiException.notFound("conversation not found");
        }
        redis.opsForSet().add(key, ids.stream().map(String::valueOf).toArray(String[]::new));
        redis.expire(key, Duration.ofMinutes(30));
        return new HashSet<>(ids);
    }

    public void assertMember(long conversationId, long userId) {
        if (!memberIds(conversationId).contains(userId)) {
            throw ApiException.forbidden("not a member of this conversation");
        }
    }

    public Conversation getById(long conversationId) {
        Conversation conversation = conversationMapper.selectById(conversationId);
        if (conversation == null) {
            throw ApiException.notFound("conversation not found");
        }
        return conversation;
    }

    public long peerOf(long conversationId, long userId) {
        return memberIds(conversationId).stream()
                .filter(id -> id != userId)
                .findFirst()
                .orElseThrow(() -> ApiException.badRequest("no peer in this conversation"));
    }

    public ConversationVO conversationVO(long conversationId, long viewerId) {
        return toVO(getById(conversationId), viewerId);
    }

    private void addMember(long conversationId, long userId, int role) {
        jdbc.update("""
                INSERT IGNORE INTO im_conversation_member(conversation_id, user_id, role)
                VALUES (?, ?, ?)
                """, conversationId, userId, role);
    }

    private ConversationVO toVO(Conversation conversation, long viewerId) {
        ConversationVO vo = new ConversationVO();
        vo.setId(conversation.getId());
        vo.setType(conversation.getType());
        vo.setName(conversation.getName());
        vo.setOwnerId(conversation.getOwnerId());
        long dbLastSeq = conversation.getLastSeq() == null ? 0L : conversation.getLastSeq();
        long lastSeq = Math.max(dbLastSeq, messageCacheService.getLastSeq(conversation.getId()));
        long readSeq = readStateStore.getReadSeq(conversation.getId(), viewerId);
        vo.setLastSeq(lastSeq);
        vo.setUnread(Math.max(0L, lastSeq - readSeq));
        vo.setCreatedAt(TimeUtils.epochMillis(conversation.getCreatedAt()));
        vo.setLastMessage(lastMessage(conversation.getId()));

        if (Conversation.TYPE_SINGLE == conversation.getType()) {
            memberIds(conversation.getId()).stream()
                    .filter(id -> id != viewerId)
                    .findFirst()
                    .ifPresent(peerId -> {
                        vo.setPeerId(peerId);
                        userService.findById(peerId).ifPresent(peer -> vo.setPeerNickname(peer.getNickname()));
                    });
            if (vo.getPeerNickname() == null && vo.getPeerId() != null) {
                vo.setPeerNickname(String.valueOf(vo.getPeerId()));
            }
        }
        return vo;
    }

    private MessageVO lastMessage(long conversationId) {
        MessageVO cached = messageCacheService.lastMessage(conversationId);
        if (cached != null) {
            return cached;
        }
        Message message = messageMapper.selectLast(conversationId);
        return message == null ? null : messageAssembler.fromEntity(message);
    }
}
