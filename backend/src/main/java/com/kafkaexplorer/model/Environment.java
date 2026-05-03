package com.kafkaexplorer.model;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;
import lombok.Builder;

import java.time.Instant;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Environment {
    private String id;
    private String name;
    private String bootstrapServers;
    private String securityProtocol;  // PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
    private String saslMechanism;     // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
    private String saslUsername;
    private String saslPassword;
    private String sslTruststoreLocation;
    private String sslTruststorePassword;
    private String color;             // UI color tag
    private String description;
    private Instant createdAt;
    private Map<String, String> additionalProperties;
}
