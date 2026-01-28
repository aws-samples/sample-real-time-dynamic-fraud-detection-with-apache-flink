package com.fraudguard.service;

import com.fraudguard.model.FraudAlert;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Service that polls FraudAlerts from DynamoDB.
 * The Flink application writes alerts to DynamoDB, and this service reads them.
 */
@Service
public class FraudAlertConsumerService {

    private DynamoDbClient dynamoDbClient;
    private ScheduledExecutorService scheduler;
    private volatile boolean running = false;
    private final Queue<FraudAlert> recentAlerts = new ConcurrentLinkedQueue<>();
    private final AtomicLong totalAlertsProcessed = new AtomicLong(0);
    private final Set<String> processedAlertIds = ConcurrentHashMap.newKeySet();

    private String tableName;
    private String region;

    @PostConstruct
    public void initialize() {
        System.out.println("=== INITIALIZING FraudAlertConsumerService (DynamoDB) ===");

        this.tableName = System.getenv().getOrDefault("DYNAMODB_ALERTS_TABLE", "FraudAlerts");
        this.region = System.getenv().getOrDefault("AWS_REGION", "us-east-1");

        System.out.println("DynamoDB Table: " + tableName);
        System.out.println("AWS Region: " + region);

        setupDynamoDbClient();
        startPolling();

        System.out.println("=== FraudAlertConsumerService INITIALIZATION COMPLETE ===");
    }

    private void setupDynamoDbClient() {
        System.out.println("=== SETTING UP DYNAMODB CLIENT ===");
        dynamoDbClient = DynamoDbClient.builder()
                .region(Region.of(region))
                .build();
        System.out.println("=== DYNAMODB CLIENT SETUP COMPLETE ===");
    }

    private void startPolling() {
        running = true;
        scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(() -> {
            if (running) {
                try {
                    pollAlerts();
                } catch (Exception e) {
                    System.err.println("Error polling DynamoDB: " + e.getMessage());
                }
            }
        }, 0, 2, TimeUnit.SECONDS);
        System.out.println("Started DynamoDB polling scheduler");
    }


    private void pollAlerts() {
        try {
            ScanRequest scanRequest = ScanRequest.builder()
                    .tableName(tableName)
                    .limit(100)
                    .build();

            ScanResponse response = dynamoDbClient.scan(scanRequest);
            System.out.println("DynamoDB scan returned " + response.items().size() + " items");

            for (Map<String, AttributeValue> item : response.items()) {
                // Primary key is alert_id (snake_case from Flink sink)
                String alertId = getStringValue(item, "alert_id", "alertId");

                if (alertId == null) {
                    System.out.println("Skipping item with no alert_id: " + item.keySet());
                    continue;
                }
                
                if (processedAlertIds.contains(alertId)) {
                    continue;
                }

                FraudAlert alert = mapToFraudAlert(item);
                if (alert != null) {
                    recentAlerts.offer(alert);
                    processedAlertIds.add(alertId);
                    totalAlertsProcessed.incrementAndGet();

                    while (recentAlerts.size() > 1000) {
                        FraudAlert removed = recentAlerts.poll();
                        if (removed != null) {
                            processedAlertIds.remove(removed.getAlertId());
                        }
                    }
                    System.out.println("Processed alert from DynamoDB: " + alertId);
                }
            }
        } catch (Exception e) {
            System.err.println("Error scanning DynamoDB: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private FraudAlert mapToFraudAlert(Map<String, AttributeValue> item) {
        try {
            FraudAlert alert = new FraudAlert();
            // Support both snake_case (from Flink sink) and camelCase field names
            alert.setAlertId(getStringValue(item, "alert_id", "alertId"));
            alert.setTransactionId(getStringValue(item, "transaction_id", "transactionId"));
            alert.setUserId(getStringValue(item, "user_id", "userId"));
            alert.setRuleId(getStringValue(item, "rule_id", "ruleId"));
            alert.setRuleName(getStringValue(item, "rule_name", "ruleName"));
            alert.setAlertType(getStringValue(item, "alert_type", "alertType"));
            alert.setSeverity(getStringValue(item, "severity"));
            alert.setStatus(getStringValue(item, "status"));
            alert.setRecommendedAction(getStringValue(item, "recommended_action", "recommendedAction"));

            String riskScore = getNumberValue(item, "risk_score", "riskScore");
            if (riskScore != null) {
                alert.setRiskScore(Integer.parseInt(riskScore));
            }

            String confidence = getNumberValue(item, "confidence");
            if (confidence != null) {
                alert.setConfidence(Double.parseDouble(confidence));
            }

            AttributeValue reasonsAttr = item.get("reasons");
            if (reasonsAttr != null && reasonsAttr.l() != null) {
                List<String> reasons = new ArrayList<>();
                for (AttributeValue av : reasonsAttr.l()) {
                    if (av.s() != null) {
                        reasons.add(av.s());
                    }
                }
                alert.setReasons(reasons);
            }

            String createdAt = getStringValue(item, "created_at", "createdAt");
            if (createdAt != null) {
                try {
                    alert.setCreatedAt(LocalDateTime.parse(createdAt));
                } catch (Exception e) {
                    alert.setCreatedAt(LocalDateTime.now());
                }
            } else {
                alert.setCreatedAt(LocalDateTime.now());
            }

            return alert;
        } catch (Exception e) {
            System.err.println("Error mapping DynamoDB item: " + e.getMessage());
            return null;
        }
    }

    private String getStringValue(Map<String, AttributeValue> item, String... keys) {
        for (String key : keys) {
            AttributeValue attr = item.get(key);
            if (attr != null && attr.s() != null) {
                return attr.s();
            }
        }
        return null;
    }

    private String getNumberValue(Map<String, AttributeValue> item, String... keys) {
        for (String key : keys) {
            AttributeValue attr = item.get(key);
            if (attr != null && attr.n() != null) {
                return attr.n();
            }
        }
        return null;
    }


    public List<FraudAlert> getRecentAlerts() {
        return new ArrayList<>(recentAlerts);
    }

    public List<FraudAlert> getRecentAlerts(int limit) {
        List<FraudAlert> alerts = new ArrayList<>(recentAlerts);
        return alerts.size() <= limit ? alerts :
                alerts.subList(Math.max(0, alerts.size() - limit), alerts.size());
    }

    public long getTotalAlertsProcessed() {
        return totalAlertsProcessed.get();
    }

    public Map<String, Object> getAlertMetrics() {
        List<FraudAlert> alerts = new ArrayList<>(recentAlerts);
        Map<String, Object> metrics = new HashMap<>();
        metrics.put("totalAlerts", alerts.size());
        metrics.put("totalAlertsProcessed", totalAlertsProcessed.get());

        Map<String, Long> severityCounts = new HashMap<>();
        Map<String, Long> alertTypeCounts = new HashMap<>();
        Map<String, Long> statusCounts = new HashMap<>();

        for (FraudAlert alert : alerts) {
            if (alert.getSeverity() != null) {
                severityCounts.merge(alert.getSeverity(), 1L, Long::sum);
            }
            if (alert.getAlertType() != null) {
                alertTypeCounts.merge(alert.getAlertType(), 1L, Long::sum);
            }
            if (alert.getStatus() != null) {
                statusCounts.merge(alert.getStatus(), 1L, Long::sum);
            }
        }

        metrics.put("severityCounts", severityCounts);
        metrics.put("alertTypeCounts", alertTypeCounts);
        metrics.put("statusCounts", statusCounts);

        LocalDateTime oneHourAgo = LocalDateTime.now().minusHours(1);
        long recentCount = alerts.stream()
                .filter(a -> a.getCreatedAt() != null && a.getCreatedAt().isAfter(oneHourAgo))
                .count();
        metrics.put("recentAlertsCount", recentCount);

        return metrics;
    }

    @PreDestroy
    public void shutdown() {
        System.out.println("Shutting down FraudAlertConsumerService...");
        running = false;

        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (dynamoDbClient != null) {
            dynamoDbClient.close();
            System.out.println("DynamoDB client closed");
        }
    }
}
