package com.linkchat.ws.dto;

import com.fasterxml.jackson.databind.JsonNode;
import lombok.Data;

@Data
public class ClientFrame {

    private String type;
    private JsonNode data;
}
