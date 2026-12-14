package com.linkchat.file.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.Data;

@Data
public class InitUploadRequest {

    @NotBlank
    @Size(max = 255)
    private String fileName;

    @NotNull
    @Min(1)
    private Long size;

    @NotBlank
    @Pattern(regexp = "^[a-fA-F0-9]{64}$", message = "must be a hex SHA-256")
    private String sha256;

    @Size(max = 128)
    private String contentType;
}
