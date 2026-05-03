package com.kafkaexplorer.model;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProduceMessageRequest {
    private String key;
    private String value;
    private Integer partition;
    private Map<String, String> headers;
}
