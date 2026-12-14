package com.linkchat.conversation.dto;

import jakarta.validation.constraints.NotNull;
import lombok.Data;

@Data
public class CreateSingleRequest {

    @NotNull
    private Long peerId;
}
