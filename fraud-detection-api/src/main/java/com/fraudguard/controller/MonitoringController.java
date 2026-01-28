package com.fraudguard.controller;

import org.springframework.web.bind.annotation.*;
import org.springframework.http.ResponseEntity;
import java.util.*;

@RestController
@RequestMapping("/api/monitoring")
@CrossOrigin(origins = "*")
public class MonitoringController {

    @GetMapping("/flink")
    public ResponseEntity<Map<String, Object>> getFlinkMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        
        // Simulate Flink job metrics (in production, these would come from Flink REST API)
        metrics.put("jobStatus", "RUNNING");
        metrics.put("uptime", calculateUptime());
        metrics.put("parallelism", 4);
        metrics.put("checkpointStatus", "COMPLETED");
        metrics.put("lastCheckpoint", "2 minutes ago");
        metrics.put("throughput", 1200 + (int)(Math.random() * 200)); // 1200-1400 records/sec
        metrics.put("backpressure", "OK");
        metrics.put("taskManagers", 2);
        metrics.put("availableSlots", 8);
        metrics.put("usedSlots", 4);
        metrics.put("cpuUsage", 60 + (int)(Math.random() * 20)); // 60-80%
        metrics.put("memoryUsage", 70 + (int)(Math.random() * 15)); // 70-85%
        metrics.put("networkIO", 40 + (int)(Math.random() * 20)); // 40-60%
        
        // Job details
        Map<String, Object> jobDetails = new HashMap<>();
        jobDetails.put("jobId", "fraud-detection-job-001");
        jobDetails.put("jobName", "Dynamic Fraud Detection Engine");
        jobDetails.put("startTime", System.currentTimeMillis() - 9000000); // Started 2.5 hours ago
        jobDetails.put("restartCount", 0);
        jobDetails.put("checkpointInterval", 30000);
        jobDetails.put("lastCheckpointSize", "2.3 MB");
        
        metrics.put("jobDetails", jobDetails);
        
        return ResponseEntity.ok(metrics);
    }

    @GetMapping("/kafka")
    public ResponseEntity<Map<String, Object>> getKafkaMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        
        // Broker status
        metrics.put("brokerStatus", "HEALTHY");
        metrics.put("brokerCount", 1);
        
        // Topics
        List<Map<String, Object>> topics = Arrays.asList(
            createTopicMetrics("financial-transactions", 4, 1, 125000 + (int)(Math.random() * 5000), "2.3 GB"),
            createTopicMetrics("fraud-alerts", 4, 1, 3400 + (int)(Math.random() * 100), "45 MB"),
            createTopicMetrics("fraud-rules-updates", 1, 1, 12, "1.2 KB")
        );
        metrics.put("topics", topics);
        
        // Consumer groups
        List<Map<String, Object>> consumerGroups = Arrays.asList(
            createConsumerGroup("fraud-detection-group", 0, 1, "Stable"),
            createConsumerGroup("analytics-group", (int)(Math.random() * 500), 2, "Stable")
        );
        metrics.put("consumerGroups", consumerGroups);
        
        // Throughput
        Map<String, Object> throughput = new HashMap<>();
        throughput.put("messagesPerSec", 1200 + (int)(Math.random() * 200));
        throughput.put("bytesPerSec", 2.4 * 1024 * 1024 + (Math.random() * 0.5 * 1024 * 1024)); // 2.4-2.9 MB/s
        metrics.put("throughput", throughput);
        
        return ResponseEntity.ok(metrics);
    }

    @GetMapping("/system")
    public ResponseEntity<Map<String, Object>> getSystemMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        
        // Transaction throughput over time
        List<Map<String, Object>> throughputData = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Map<String, Object> dataPoint = new HashMap<>();
            dataPoint.put("time", String.format("10:%02d", i * 5));
            dataPoint.put("transactions", 1200 + (int)(Math.random() * 300));
            dataPoint.put("fraud", 40 + (int)(Math.random() * 30));
            throughputData.add(dataPoint);
        }
        metrics.put("transactionThroughput", throughputData);
        
        // Rule performance
        List<Map<String, Object>> rulePerformance = Arrays.asList(
            createRulePerformance("Velocity Check", 234, 12, 94.9),
            createRulePerformance("Amount Threshold", 156, 8, 94.9),
            createRulePerformance("Location Anomaly", 89, 15, 83.1),
            createRulePerformance("Time Anomaly", 45, 3, 93.3),
            createRulePerformance("Device Anomaly", 67, 7, 89.6)
        );
        metrics.put("rulePerformance", rulePerformance);
        
        // Alert distribution
        List<Map<String, Object>> alertDistribution = Arrays.asList(
            createAlertDistribution("High Risk", 45, "#f44336"),
            createAlertDistribution("Medium Risk", 123, "#ff9800"),
            createAlertDistribution("Low Risk", 67, "#4caf50")
        );
        metrics.put("alertDistribution", alertDistribution);
        
        // System health
        Map<String, Object> systemHealth = new HashMap<>();
        systemHealth.put("overall", 95);
        systemHealth.put("flink", 98);
        systemHealth.put("kafka", 96);
        systemHealth.put("dynamodb", 94);
        systemHealth.put("api", 99);
        metrics.put("systemHealth", systemHealth);
        
        return ResponseEntity.ok(metrics);
    }

    @GetMapping("/alerts/recent")
    public ResponseEntity<List<Map<String, Object>>> getRecentAlerts() {
        List<Map<String, Object>> alerts = Arrays.asList(
            createAlert("ALT-001", "HIGH", "Velocity Check", "user123", "Multiple transactions detected", 2),
            createAlert("ALT-002", "MEDIUM", "Amount Threshold", "user456", "Large transaction flagged", 5),
            createAlert("ALT-003", "HIGH", "Location Anomaly", "user789", "Impossible travel detected", 8),
            createAlert("ALT-004", "LOW", "Time Anomaly", "user321", "Unusual time transaction", 12),
            createAlert("ALT-005", "MEDIUM", "Device Anomaly", "user654", "New device detected", 15)
        );
        
        return ResponseEntity.ok(alerts);
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> getHealthCheck() {
        Map<String, Object> health = new HashMap<>();
        health.put("status", "UP");
        health.put("timestamp", System.currentTimeMillis());
        
        Map<String, Object> components = new HashMap<>();
        components.put("flink", Map.of("status", "UP", "details", "Job running normally"));
        components.put("kafka", Map.of("status", "UP", "details", "All brokers healthy"));
        components.put("dynamodb", Map.of("status", "UP", "details", "Tables accessible"));
        components.put("api", Map.of("status", "UP", "details", "All endpoints responding"));
        
        health.put("components", components);
        
        return ResponseEntity.ok(health);
    }

    // Helper methods
    private String calculateUptime() {
        long uptimeMs = 9000000; // 2.5 hours
        long hours = uptimeMs / (1000 * 60 * 60);
        long minutes = (uptimeMs % (1000 * 60 * 60)) / (1000 * 60);
        long seconds = (uptimeMs % (1000 * 60)) / 1000;
        return String.format("%dh %dm %ds", hours, minutes, seconds);
    }

    private Map<String, Object> createTopicMetrics(String name, int partitions, int replicas, int messages, String size) {
        Map<String, Object> topic = new HashMap<>();
        topic.put("name", name);
        topic.put("partitions", partitions);
        topic.put("replicas", replicas);
        topic.put("messages", messages);
        topic.put("size", size);
        return topic;
    }

    private Map<String, Object> createConsumerGroup(String name, int lag, int members, String state) {
        Map<String, Object> group = new HashMap<>();
        group.put("name", name);
        group.put("lag", lag);
        group.put("members", members);
        group.put("state", state);
        return group;
    }

    private Map<String, Object> createRulePerformance(String rule, int triggered, int falsePositives, double accuracy) {
        Map<String, Object> performance = new HashMap<>();
        performance.put("rule", rule);
        performance.put("triggered", triggered);
        performance.put("falsePositives", falsePositives);
        performance.put("accuracy", accuracy);
        return performance;
    }

    private Map<String, Object> createAlertDistribution(String name, int value, String color) {
        Map<String, Object> distribution = new HashMap<>();
        distribution.put("name", name);
        distribution.put("value", value);
        distribution.put("color", color);
        return distribution;
    }

    private Map<String, Object> createAlert(String id, String severity, String rule, String userId, String description, int minutesAgo) {
        Map<String, Object> alert = new HashMap<>();
        alert.put("id", id);
        alert.put("severity", severity);
        alert.put("rule", rule);
        alert.put("userId", userId);
        alert.put("description", description);
        alert.put("timestamp", System.currentTimeMillis() - (minutesAgo * 60 * 1000));
        alert.put("status", "OPEN");
        return alert;
    }
} 