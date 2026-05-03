package com.kafkaexplorer.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BrokerInfo {
    private int id;
    private String host;
    private int port;
    private boolean controller;
    private String rack;
}
