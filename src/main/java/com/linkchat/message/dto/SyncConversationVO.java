package com.linkchat.message.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

@Data
@AllArgsConstructor
public class SyncConversationVO {

    @JsonSerialize(using = ToStringSerializer.class)
    private Long conversationId;
    private long latestSeq;
    private long readSeq;
    private long unread;
    private List<MessageVO> messages;
}
