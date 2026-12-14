package com.linkchat.file.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class InitUploadResponse {

    @JsonSerialize(using = ToStringSerializer.class)
    private Long fileId;
    private String uploadId;
    private long chunkSize;
    private int totalParts;
    private boolean instant;
    private String downloadUrl;
}
