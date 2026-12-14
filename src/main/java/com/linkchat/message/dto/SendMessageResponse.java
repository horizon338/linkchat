package com.linkchat.message.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SendMessageResponse {

    private String clientMsgId;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long messageId;
    private long seq;
    @JsonSerialize(using = ToStringSerializer.class)
    private Long conversationId;
    private long timestamp;
}
