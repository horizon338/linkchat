package com.linkchat.conversation.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.List;

@Data
public class CreateGroupRequest {

    @NotBlank
    @Size(max = 64)
    private String name;

    @NotEmpty
    private List<Long> memberIds;
}
