package com.kafkaexplorer.model;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreateTopicRequest {
    private String name;
    private int partitions = 1;
    private short replicationFactor = 1;
    private Map<String, String> configs;
}
