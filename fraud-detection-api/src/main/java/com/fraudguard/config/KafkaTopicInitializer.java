package com.fraudguard.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

@Component
public class KafkaTopicInitializer {

    private static final Logger logger = LoggerFactory.getLogger(KafkaTopicInitializer.class);

    @Value("${kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${spring.profiles.active:local}")
    private String activeProfile;

    @EventListener(ApplicationReadyEvent.class)
    public void createTopics() {
        logger.info("Initializing Kafka topics on cluster: {}", bootstrapServers);
        
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // Use AWS MSK IAM Authentication only for AWS profile
        if ("aws".equals(activeProfile)) {
            logger.info("Using AWS MSK IAM authentication");
            props.put("security.protocol", "SASL_SSL");
            props.put("sasl.mechanism", "AWS_MSK_IAM");
            props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
            props.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
            // Set AWS region for IAM auth
            String region = System.getenv().getOrDefault("AWS_REGION", "eu-west-2");
            props.put("aws.region", region);
            logger.info("AWS Region for MSK IAM: {}", region);
        } else {
            logger.info("Using PLAINTEXT authentication for local development");
            props.put("security.protocol", "PLAINTEXT");
        }
        
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "60000");

        try (AdminClient adminClient = AdminClient.create(props)) {
            // Define topics - use replication factor 1 for local, 2 for AWS
            short replicationFactor = "aws".equals(activeProfile) ? (short) 2 : (short) 1;
            
            List<NewTopic> topics = Arrays.asList(
                new NewTopic("financial-transactions", 4, replicationFactor)
                    .configs(java.util.Map.of("retention.ms", "86400000")), // 24 hours
                new NewTopic("fraud-alerts", 4, replicationFactor)
                    .configs(java.util.Map.of("retention.ms", "604800000")), // 7 days
                new NewTopic("fraud-rules-updates", 1, replicationFactor)
                    .configs(java.util.Map.of("retention.ms", "2592000000")) // 30 days
            );

            // Create topics (idempotent - won't fail if they exist)
            adminClient.createTopics(topics).all().get(60, TimeUnit.SECONDS);
            logger.info("✅ Kafka topics created successfully");
            
            // List topics to verify
            var topicNames = adminClient.listTopics().names().get(30, TimeUnit.SECONDS);
            logger.info("Available topics: {}", topicNames);
            
        } catch (org.apache.kafka.common.errors.TopicExistsException e) {
            logger.info("Topics already exist - skipping creation");
        } catch (Exception e) {
            logger.error("Failed to create Kafka topics: {}", e.getMessage());
            logger.warn("Topics will be auto-created on first use if auto.create.topics.enable=true");
        }
    }
}
