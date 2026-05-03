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
@RequestMapping("/api/environments/{envId}")
@RequiredArgsConstructor
public class ClusterController {

    private final EnvironmentService environmentService;
    private final KafkaClientService kafkaClientService;

    @GetMapping("/cluster")
    public ResponseEntity<ApiResponse<ClusterInfo>> getClusterInfo(@PathVariable String envId) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        return ResponseEntity.ok(ApiResponse.ok(kafkaClientService.getClusterInfo(env)));
                    } catch (Exception e) {
                        log.error("Error getting cluster info: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<ClusterInfo>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/topics")
    public ResponseEntity<ApiResponse<List<TopicInfo>>> listTopics(@PathVariable String envId) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        return ResponseEntity.ok(ApiResponse.ok(kafkaClientService.listTopics(env)));
                    } catch (Exception e) {
                        log.error("Error listing topics: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<List<TopicInfo>>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/topics/{topic}")
    public ResponseEntity<ApiResponse<TopicInfo>> getTopicDetail(
            @PathVariable String envId, @PathVariable String topic) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        return ResponseEntity.ok(ApiResponse.ok(kafkaClientService.getTopicDetail(env, topic)));
                    } catch (Exception e) {
                        log.error("Error getting topic detail: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<TopicInfo>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/topics")
    public ResponseEntity<ApiResponse<Void>> createTopic(
            @PathVariable String envId, @RequestBody CreateTopicRequest request) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        kafkaClientService.createTopic(env, request);
                        return ResponseEntity.ok(ApiResponse.<Void>ok("Topic '" + request.getName() + "' created", null));
                    } catch (Exception e) {
                        log.error("Error creating topic: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<Void>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @DeleteMapping("/topics/{topic}")
    public ResponseEntity<ApiResponse<Void>> deleteTopic(
            @PathVariable String envId, @PathVariable String topic) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        kafkaClientService.deleteTopic(env, topic);
                        return ResponseEntity.ok(ApiResponse.<Void>ok("Topic '" + topic + "' deleted", null));
                    } catch (Exception e) {
                        log.error("Error deleting topic: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<Void>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/topics/{topic}/messages")
    public ResponseEntity<ApiResponse<List<KafkaMessage>>> getMessages(
            @PathVariable String envId,
            @PathVariable String topic,
            @RequestParam(defaultValue = "100") int limit,
            @RequestParam(required = false) Integer partition,
            @RequestParam(required = false) Long fromOffset) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        List<KafkaMessage> messages = kafkaClientService.getMessages(env, topic, limit, partition, fromOffset);
                        return ResponseEntity.ok(ApiResponse.ok(messages));
                    } catch (Exception e) {
                        log.error("Error getting messages: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<List<KafkaMessage>>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/topics/{topic}/messages")
    public ResponseEntity<ApiResponse<Void>> produceMessage(
            @PathVariable String envId,
            @PathVariable String topic,
            @RequestBody ProduceMessageRequest request) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        kafkaClientService.produceMessage(env, topic, request);
                        return ResponseEntity.ok(ApiResponse.<Void>ok("Message produced successfully", null));
                    } catch (Exception e) {
                        log.error("Error producing message: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<Void>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<ApiResponse<List<ConsumerGroup>>> listConsumerGroups(@PathVariable String envId) {
        return environmentService.getById(envId)
                .map(env -> {
                    try {
                        return ResponseEntity.ok(ApiResponse.ok(kafkaClientService.listConsumerGroups(env)));
                    } catch (Exception e) {
                        log.error("Error listing consumer groups: {}", e.getMessage());
                        return ResponseEntity.ok(ApiResponse.<List<ConsumerGroup>>error(e.getMessage()));
                    }
                }).orElse(ResponseEntity.notFound().build());
    }
}
