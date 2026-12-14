package com.linkchat.file.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PartsResponse {

    private long chunkSize;
    private int totalParts;
    private List<Integer> uploadedParts;
    private List<PartUrl> parts;

    public record PartUrl(int partNumber, String url) {
    }
}
