package com.linkchat.message.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageVO {

    @JsonSerialize(using = ToStringSerializer.class)
    private Long id;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long conversationId;
    private long seq;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long senderId;
    private String clientMsgId;
    private String type;
    private String content;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long fileId;
    private JsonNode extra;
    private long createdAt;
    private String status;
}
