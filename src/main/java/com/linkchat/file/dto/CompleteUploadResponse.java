package com.linkchat.file.dto;

import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CompleteUploadResponse {

    @JsonSerialize(using = ToStringSerializer.class)
    private Long fileId;
    private String url;
    private long size;
    private String sha256;
    private String contentType;
}
