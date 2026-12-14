package com.linkchat.message.dto;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
public class SendMessageRequest {

    @Size(max = 64)
    private String clientMsgId;

    @Pattern(regexp = "TEXT|IMAGE|FILE|SYSTEM", message = "must be TEXT, IMAGE, FILE or SYSTEM")
    private String type = "TEXT";

    @Size(max = 8000)
    private String content;

    private Long fileId;

    private JsonNode extra;
}
