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
public class PartitionInfo {
    private int partition;
    private int leader;
    private List<Integer> replicas;
    private List<Integer> inSyncReplicas;
    private long beginningOffset;
    private long endOffset;
    private long messageCount;
}
