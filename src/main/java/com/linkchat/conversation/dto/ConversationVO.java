package com.linkchat.conversation.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import com.linkchat.message.dto.MessageVO;
import lombok.Data;

@Data
public class ConversationVO {

    @JsonSerialize(using = ToStringSerializer.class)
    private Long id;
    private Integer type;
    private String name;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long ownerId;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long peerId;
    private String peerNickname;
    private long lastSeq;
    private long unread;
    private MessageVO lastMessage;
    private long createdAt;
}
