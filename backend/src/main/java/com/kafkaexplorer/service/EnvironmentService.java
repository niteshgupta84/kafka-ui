package com.kafkaexplorer.service;

import com.kafkaexplorer.model.Environment;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.io.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class EnvironmentService {

    private final Map<String, Environment> environments = new ConcurrentHashMap<>();
    private final ObjectMapper mapper;
    private static final String STORAGE_FILE = System.getProperty("user.home") + "/.kafka-explorer/environments.json";

    public EnvironmentService() {
        this.mapper = new ObjectMapper();
        this.mapper.registerModule(new JavaTimeModule());
        this.mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        loadFromDisk();
    }

    public List<Environment> getAll() {
        List<Environment> list = new ArrayList<>(environments.values());
        list.sort(Comparator.comparing(Environment::getName));
        return list;
    }

    public Optional<Environment> getById(String id) {
        return Optional.ofNullable(environments.get(id));
    }

    public Environment save(Environment env) {
        if (env.getId() == null || env.getId().isEmpty()) {
            env.setId(UUID.randomUUID().toString());
            env.setCreatedAt(Instant.now());
        }
        environments.put(env.getId(), env);
        saveToDisk();
        return env;
    }

    public boolean delete(String id) {
        boolean removed = environments.remove(id) != null;
        if (removed) saveToDisk();
        return removed;
    }

    @SuppressWarnings("unchecked")
    private void loadFromDisk() {
        File file = new File(STORAGE_FILE);
        if (!file.exists()) {
            // Load demo environments
            loadDemoEnvironments();
            return;
        }
        try {
            List<Environment> list = mapper.readValue(file, mapper.getTypeFactory()
                    .constructCollectionType(List.class, Environment.class));
            list.forEach(e -> environments.put(e.getId(), e));
            log.info("Loaded {} environments from disk", environments.size());
        } catch (Exception e) {
            log.warn("Failed to load environments from disk: {}", e.getMessage());
            loadDemoEnvironments();
        }
    }

    private void loadDemoEnvironments() {
        Environment local = Environment.builder()
                .id("demo-local")
                .name("Local Development")
                .bootstrapServers("localhost:9092")
                .securityProtocol("PLAINTEXT")
                .color("#22c55e")
                .description("Local Kafka for development")
                .createdAt(Instant.now())
                .build();
        environments.put(local.getId(), local);
    }

    private void saveToDisk() {
        try {
            File file = new File(STORAGE_FILE);
            file.getParentFile().mkdirs();
            mapper.writeValue(file, new ArrayList<>(environments.values()));
        } catch (Exception e) {
            log.warn("Failed to save environments to disk: {}", e.getMessage());
        }
    }
}
