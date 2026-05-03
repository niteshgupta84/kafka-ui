package com.kafkaexplorer.service;

import com.kafkaexplorer.model.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Slf4j
@Service
public class KafkaClientService {

    private Properties buildAdminProperties(Environment env) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, env.getBootstrapServers());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
        applySecurity(props, env);
        if (env.getAdditionalProperties() != null) {
            props.putAll(env.getAdditionalProperties());
        }
        return props;
    }

    private Properties buildConsumerProperties(Environment env) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, env.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "kafka-explorer-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        applySecurity(props, env);
        return props;
    }

    private Properties buildProducerProperties(Environment env) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, env.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, "3");
        applySecurity(props, env);
        return props;
    }

    private void applySecurity(Properties props, Environment env) {
        if (env.getSecurityProtocol() != null && !env.getSecurityProtocol().isEmpty()
                && !env.getSecurityProtocol().equals("PLAINTEXT")) {
            props.put("security.protocol", env.getSecurityProtocol());
        }
        if (env.getSaslMechanism() != null && !env.getSaslMechanism().isEmpty()) {
            props.put("sasl.mechanism", env.getSaslMechanism());
            if (env.getSaslUsername() != null && env.getSaslPassword() != null) {
                String jaas = String.format(
                    "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";",
                    env.getSaslUsername(), env.getSaslPassword());
                props.put("sasl.jaas.config", jaas);
            }
        }
        if (env.getSslTruststoreLocation() != null) {
            props.put("ssl.truststore.location", env.getSslTruststoreLocation());
            props.put("ssl.truststore.password", env.getSslTruststorePassword());
        }
    }

    // ==================== CLUSTER ====================

    public ClusterInfo getClusterInfo(Environment env) throws Exception {
        long start = System.currentTimeMillis();
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            DescribeClusterResult clusterResult = admin.describeCluster();
            String clusterId = clusterResult.clusterId().get(10, TimeUnit.SECONDS);
            Collection<Node> nodes = clusterResult.nodes().get(10, TimeUnit.SECONDS);
            Node controller = clusterResult.controller().get(10, TimeUnit.SECONDS);

            List<BrokerInfo> brokers = nodes.stream().map(node -> BrokerInfo.builder()
                    .id(node.id())
                    .host(node.host())
                    .port(node.port())
                    .controller(controller != null && controller.id() == node.id())
                    .rack(node.rack())
                    .build()).collect(Collectors.toList());

            ListTopicsResult topicsResult = admin.listTopics(new ListTopicsOptions().listInternal(false));
            int topicCount = topicsResult.names().get(10, TimeUnit.SECONDS).size();

            ListConsumerGroupsResult cgResult = admin.listConsumerGroups();
            int cgCount = cgResult.all().get(10, TimeUnit.SECONDS).size();

            long elapsed = System.currentTimeMillis() - start;

            return ClusterInfo.builder()
                    .clusterId(clusterId)
                    .environmentId(env.getId())
                    .environmentName(env.getName())
                    .healthy(true)
                    .status("HEALTHY")
                    .brokerCount(brokers.size())
                    .topicCount(topicCount)
                    .consumerGroupCount(cgCount)
                    .brokers(brokers)
                    .responseTimeMs(elapsed)
                    .build();
        }
    }

    // ==================== TOPICS ====================

    public List<TopicInfo> listTopics(Environment env) throws Exception {
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            ListTopicsOptions opts = new ListTopicsOptions().listInternal(true);
            Set<String> topicNames = admin.listTopics(opts).names().get(15, TimeUnit.SECONDS);

            DescribeTopicsResult describeResult = admin.describeTopics(topicNames);
            Map<String, TopicDescription> descriptions = describeResult.allTopicNames().get(15, TimeUnit.SECONDS);

            // Get configs for all topics
            List<ConfigResource> configResources = topicNames.stream()
                    .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                    .collect(Collectors.toList());
            Map<ConfigResource, Config> configs = admin.describeConfigs(configResources).all().get(15, TimeUnit.SECONDS);

            List<TopicInfo> topics = new ArrayList<>();
            for (Map.Entry<String, TopicDescription> entry : descriptions.entrySet()) {
                String topicName = entry.getKey();
                TopicDescription desc = entry.getValue();

                Map<String, String> topicConfigs = new HashMap<>();
                ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
                if (configs.containsKey(resource)) {
                    configs.get(resource).entries().forEach(ce ->
                            topicConfigs.put(ce.name(), ce.value()));
                }

                List<PartitionInfo> partitionInfos = desc.partitions().stream().map(p -> PartitionInfo.builder()
                        .partition(p.partition())
                        .leader(p.leader() != null ? p.leader().id() : -1)
                        .replicas(p.replicas().stream().map(Node::id).collect(Collectors.toList()))
                        .inSyncReplicas(p.isr().stream().map(Node::id).collect(Collectors.toList()))
                        .build()).collect(Collectors.toList());

                // Determine status
                String status = "HEALTHY";
                for (org.apache.kafka.common.PartitionInfo p : desc.partitions().stream()
                        .map(tp -> new org.apache.kafka.common.PartitionInfo(
                                topicName, tp.partition(), tp.leader(),
                                tp.replicas().toArray(new Node[0]),
                                tp.isr().toArray(new Node[0])))
                        .collect(Collectors.toList())) {
                    if (p.leader() == null) { status = "OFFLINE"; break; }
                    if (p.inSyncReplicas().length < p.replicas().length) { status = "UNDER_REPLICATED"; }
                }

                topics.add(TopicInfo.builder()
                        .name(topicName)
                        .partitions(desc.partitions().size())
                        .replicationFactor((short) (desc.partitions().isEmpty() ? 1 :
                                desc.partitions().get(0).replicas().size()))
                        .partitionDetails(partitionInfos)
                        .configs(topicConfigs)
                        .internal(desc.isInternal())
                        .status(status)
                        .build());
            }

            topics.sort(Comparator.comparing(TopicInfo::getName));
            return topics;
        }
    }

    public TopicInfo getTopicDetail(Environment env, String topicName) throws Exception {
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            DescribeTopicsResult describeResult = admin.describeTopics(Collections.singleton(topicName));
            TopicDescription desc = describeResult.allTopicNames().get(10, TimeUnit.SECONDS).get(topicName);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
            Map<ConfigResource, Config> configs = admin.describeConfigs(Collections.singleton(resource))
                    .all().get(10, TimeUnit.SECONDS);

            Map<String, String> topicConfigs = new LinkedHashMap<>();
            if (configs.containsKey(resource)) {
                configs.get(resource).entries().stream()
                        .sorted(Comparator.comparing(ConfigEntry::name))
                        .forEach(ce -> topicConfigs.put(ce.name(), ce.value()));
            }

            // Get offsets
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(buildConsumerProperties(env))) {
                List<TopicPartition> tps = desc.partitions().stream()
                        .map(p -> new TopicPartition(topicName, p.partition()))
                        .collect(Collectors.toList());

                Map<TopicPartition, Long> beginOffsets = consumer.beginningOffsets(tps);
                Map<TopicPartition, Long> endOffsets = consumer.endOffsets(tps);

                List<PartitionInfo> partitionInfos = desc.partitions().stream().map(p -> {
                    TopicPartition tp = new TopicPartition(topicName, p.partition());
                    long begin = beginOffsets.getOrDefault(tp, 0L);
                    long end = endOffsets.getOrDefault(tp, 0L);
                    return PartitionInfo.builder()
                            .partition(p.partition())
                            .leader(p.leader() != null ? p.leader().id() : -1)
                            .replicas(p.replicas().stream().map(Node::id).collect(Collectors.toList()))
                            .inSyncReplicas(p.isr().stream().map(Node::id).collect(Collectors.toList()))
                            .beginningOffset(begin)
                            .endOffset(end)
                            .messageCount(Math.max(0, end - begin))
                            .build();
                }).collect(Collectors.toList());

                long totalMessages = partitionInfos.stream().mapToLong(PartitionInfo::getMessageCount).sum();

                return TopicInfo.builder()
                        .name(topicName)
                        .partitions(desc.partitions().size())
                        .replicationFactor((short) (desc.partitions().isEmpty() ? 1 :
                                desc.partitions().get(0).replicas().size()))
                        .messageCount(totalMessages)
                        .partitionDetails(partitionInfos)
                        .configs(topicConfigs)
                        .internal(desc.isInternal())
                        .status("HEALTHY")
                        .build();
            }
        }
    }

    public void createTopic(Environment env, CreateTopicRequest request) throws Exception {
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            NewTopic newTopic = new NewTopic(request.getName(), request.getPartitions(), request.getReplicationFactor());
            if (request.getConfigs() != null && !request.getConfigs().isEmpty()) {
                newTopic.configs(request.getConfigs());
            }
            admin.createTopics(Collections.singleton(newTopic)).all().get(15, TimeUnit.SECONDS);
        }
    }

    public void deleteTopic(Environment env, String topicName) throws Exception {
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            admin.deleteTopics(Collections.singleton(topicName)).all().get(15, TimeUnit.SECONDS);
        }
    }

    // ==================== MESSAGES ====================

    public List<KafkaMessage> getMessages(Environment env, String topic, int maxMessages,
                                           Integer partition, Long fromOffset) throws Exception {
        Properties props = buildConsumerProperties(env);
        List<KafkaMessage> messages = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> tps;
            if (partition != null) {
                tps = Collections.singletonList(new TopicPartition(topic, partition));
            } else {
                List<org.apache.kafka.common.PartitionInfo> pInfos = consumer.partitionsFor(topic);
                tps = pInfos.stream()
                        .map(p -> new TopicPartition(topic, p.partition()))
                        .collect(Collectors.toList());
            }

            consumer.assign(tps);

            if (fromOffset != null) {
                tps.forEach(tp -> consumer.seek(tp, fromOffset));
            } else {
                consumer.seekToBeginning(tps);
            }

            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(tps);
            boolean hasMore = tps.stream().anyMatch(tp -> consumer.position(tp) < endOffsets.getOrDefault(tp, 0L));

            int pollCount = 0;
            while (messages.size() < maxMessages && hasMore && pollCount < 20) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                pollCount++;
                if (records.isEmpty()) break;

                for (ConsumerRecord<String, String> record : records) {
                    if (messages.size() >= maxMessages) break;
                    Map<String, String> headers = new LinkedHashMap<>();
                    record.headers().forEach(h -> headers.put(h.key(), new String(h.value())));

                    messages.add(KafkaMessage.builder()
                            .offset(record.offset())
                            .partition(record.partition())
                            .key(record.key())
                            .value(record.value())
                            .timestamp(Instant.ofEpochMilli(record.timestamp()))
                            .timestampType(record.timestampType().name())
                            .headers(headers)
                            .valueSize(record.value() != null ? record.value().length() : 0)
                            .topic(record.topic())
                            .build());
                }

                hasMore = tps.stream().anyMatch(tp -> consumer.position(tp) < endOffsets.getOrDefault(tp, 0L));
            }
        }

        return messages;
    }

    public void produceMessage(Environment env, String topic, ProduceMessageRequest request) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(buildProducerProperties(env))) {
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    topic, request.getPartition(), request.getKey(), request.getValue());
            if (request.getHeaders() != null) {
                request.getHeaders().forEach((k, v) -> record.headers().add(k, v.getBytes()));
            }
            producer.send(record).get(10, TimeUnit.SECONDS);
        }
    }

    // ==================== CONSUMER GROUPS ====================

    public List<ConsumerGroup> listConsumerGroups(Environment env) throws Exception {
        try (AdminClient admin = AdminClient.create(buildAdminProperties(env))) {
            Collection<ConsumerGroupListing> listings = admin.listConsumerGroups().all().get(15, TimeUnit.SECONDS);

            List<String> groupIds = listings.stream()
                    .map(ConsumerGroupListing::groupId)
                    .collect(Collectors.toList());

            Map<String, ConsumerGroupDescription> descriptions =
                    admin.describeConsumerGroups(groupIds).all().get(15, TimeUnit.SECONDS);

            List<ConsumerGroup> groups = new ArrayList<>();
            for (ConsumerGroupDescription desc : descriptions.values()) {
                List<ConsumerGroupMember> members = desc.members().stream().map(m -> ConsumerGroupMember.builder()
                        .memberId(m.memberId())
                        .clientId(m.clientId())
                        .clientHost(m.host())
                        .assignedPartitions(m.assignment().topicPartitions().size())
                        .build()).collect(Collectors.toList());

                groups.add(ConsumerGroup.builder()
                        .groupId(desc.groupId())
                        .state(desc.state().toString())
                        .protocolType(desc.partitionAssignor())
                        .memberCount(members.size())
                        .members(members)
                        .build());
            }

            groups.sort(Comparator.comparing(ConsumerGroup::getGroupId));
            return groups;
        }
    }
}
