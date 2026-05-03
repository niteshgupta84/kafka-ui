package com.kafkaexplorer.controller;

import com.kafkaexplorer.model.*;
import com.kafkaexplorer.service.EnvironmentService;
import com.kafkaexplorer.service.KafkaClientService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Slf4j
@RestController
@RequestMapping("/api/environments")
@RequiredArgsConstructor
public class EnvironmentController {

    private final EnvironmentService environmentService;
    private final KafkaClientService kafkaClientService;

    @GetMapping
    public ResponseEntity<ApiResponse<List<Environment>>> listEnvironments() {
        return ResponseEntity.ok(ApiResponse.ok(environmentService.getAll()));
    }

    @GetMapping("/{id}")
    public ResponseEntity<ApiResponse<Environment>> getEnvironment(@PathVariable String id) {
        return environmentService.getById(id)
                .map(env -> ResponseEntity.ok(ApiResponse.ok(env)))
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping
    public ResponseEntity<ApiResponse<Environment>> createEnvironment(@RequestBody Environment env) {
        Environment saved = environmentService.save(env);
        return ResponseEntity.ok(ApiResponse.ok("Environment saved", saved));
    }

    @PutMapping("/{id}")
    public ResponseEntity<ApiResponse<Environment>> updateEnvironment(
            @PathVariable String id, @RequestBody Environment env) {
        env.setId(id);
        Environment saved = environmentService.save(env);
        return ResponseEntity.ok(ApiResponse.ok("Environment updated", saved));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<ApiResponse<Void>> deleteEnvironment(@PathVariable String id) {
        environmentService.delete(id);
        return ResponseEntity.ok(ApiResponse.ok("Environment deleted", null));
    }

    @PostMapping("/{id}/test")
    public ResponseEntity<ApiResponse<ClusterInfo>> testConnection(@PathVariable String id) {
        return environmentService.getById(id)
                .map(env -> {
                    try {
                        ClusterInfo info = kafkaClientService.getClusterInfo(env);
                        return ResponseEntity.ok(ApiResponse.ok("Connection successful", info));
                    } catch (Exception e) {
                        log.error("Connection test failed for env {}: {}", id, e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<ClusterInfo>error("Connection failed: " + e.getMessage()));
                    }
                })
                .orElse(ResponseEntity.notFound().build());
    }
}
