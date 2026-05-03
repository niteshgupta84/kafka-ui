package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumerGroupMember {
    private String memberId;
    private String clientId;
    private String clientHost;
    private int assignedPartitions;
}
