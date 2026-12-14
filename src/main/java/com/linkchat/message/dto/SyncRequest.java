package com.linkchat.message.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

import java.util.List;

@Data
public class SyncRequest {

    @NotEmpty
    @Valid
    private List<Cursor> cursors;

    @Data
    public static class Cursor {

        @NotNull
        private Long conversationId;

        private long lastSeq;
    }
}
