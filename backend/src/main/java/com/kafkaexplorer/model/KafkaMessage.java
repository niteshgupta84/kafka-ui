package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class KafkaMessage {
    private long offset;
    private int partition;
    private String key;
    private String value;
    private Instant timestamp;
    private String timestampType;
    private Map<String, String> headers;
    private int valueSize;
    private String topic;
}
