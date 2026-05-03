package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopicPartitionLag {
    private String topic;
    private int partition;
    private long currentOffset;
    private long logEndOffset;
    private long lag;
}
