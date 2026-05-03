package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ClusterInfo {
    private String clusterId;
    private String environmentId;
    private String environmentName;
    private boolean healthy;
    private String status;
    private int brokerCount;
    private int topicCount;
    private int consumerGroupCount;
    private List<BrokerInfo> brokers;
    private String kafkaVersion;
    private long responseTimeMs;
}
