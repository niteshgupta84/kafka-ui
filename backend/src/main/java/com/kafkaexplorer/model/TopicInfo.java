package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopicInfo {
    private String name;
    private int partitions;
    private short replicationFactor;
    private long messageCount;
    private long totalSize;
    private List<PartitionInfo> partitionDetails;
    private Map<String, String> configs;
    private boolean internal;
    private String status; // HEALTHY, UNDER_REPLICATED, OFFLINE
}
