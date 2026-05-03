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
public class ConsumerGroup {
    private String groupId;
    private String state;
    private String protocolType;
    private String protocol;
    private int memberCount;
    private long totalLag;
    private List<ConsumerGroupMember> members;
    private List<TopicPartitionLag> topicLags;
}
