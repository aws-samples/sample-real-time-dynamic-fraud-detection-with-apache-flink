package com.example.fsi.sink;

import com.example.fsi.model.FraudAlert;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.connector.base.sink.writer.ElementConverter;
import org.apache.flink.connector.dynamodb.sink.DynamoDbSink;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequest;
import org.apache.flink.connector.dynamodb.sink.DynamoDbWriteRequestType;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Factory for creating DynamoDB sink for FraudAlert objects.
 * Uses Flink 1.20 DynamoDB connector.
 */
public class FraudAlertDynamoDbSink {

    /**
     * Creates a DynamoDB sink for FraudAlert objects.
     *
     * @param tableName The DynamoDB table name
     * @param region    The AWS region
     * @return DynamoDbSink configured for FraudAlert
     */
    public static DynamoDbSink<FraudAlert> create(String tableName, String region) {
        // Set AWS region as system property for SDK to pick up
        if (region != null && !region.isEmpty()) {
            System.setProperty("aws.region", region);
        }
        
        Properties sinkProperties = new Properties();
        sinkProperties.setProperty("aws.region", region != null ? region : "us-east-1");
        
        return DynamoDbSink.<FraudAlert>builder()
                .setTableName(tableName)
                .setElementConverter(new FraudAlertElementConverter())
                .setOverwriteByPartitionKeys(java.util.Arrays.asList("alert_id", "created_at"))
                .setDynamoDbProperties(sinkProperties)
                .build();
    }

    /**
     * Converts FraudAlert objects to DynamoDB write requests.
     */
    public static class FraudAlertElementConverter implements ElementConverter<FraudAlert, DynamoDbWriteRequest> {

        @Override
        public DynamoDbWriteRequest apply(FraudAlert alert, SinkWriter.Context context) {
            Map<String, AttributeValue> item = new HashMap<>();

            // Primary key (composite: alert_id + created_at)
            item.put("alert_id", AttributeValue.builder().s(alert.getAlertId()).build());
            item.put("created_at", AttributeValue.builder().s(
                alert.getCreatedAt() != null ? alert.getCreatedAt().toString() : java.time.LocalDateTime.now().toString()
            ).build());

            // Core fields
            putStringIfNotNull(item, "transaction_id", alert.getTransactionId());
            putStringIfNotNull(item, "user_id", alert.getUserId());
            putStringIfNotNull(item, "rule_id", alert.getRuleId());
            putStringIfNotNull(item, "rule_name", alert.getRuleName());

            // Enum fields as strings
            if (alert.getAlertType() != null) {
                item.put("alert_type", AttributeValue.builder().s(alert.getAlertType().name()).build());
            }
            if (alert.getSeverity() != null) {
                item.put("severity", AttributeValue.builder().s(alert.getSeverity().name()).build());
            }
            if (alert.getStatus() != null) {
                item.put("status", AttributeValue.builder().s(alert.getStatus().name()).build());
            }
            if (alert.getRecommendedAction() != null) {
                item.put("recommended_action", AttributeValue.builder().s(alert.getRecommendedAction().name()).build());
            }

            // Numeric fields
            item.put("risk_score", AttributeValue.builder().n(String.valueOf(alert.getRiskScore())).build());
            item.put("confidence", AttributeValue.builder().n(String.valueOf(alert.getConfidence())).build());

            // Reasons as string list
            if (alert.getReasons() != null && !alert.getReasons().isEmpty()) {
                List<AttributeValue> reasonsList = new ArrayList<>();
                for (String reason : alert.getReasons()) {
                    reasonsList.add(AttributeValue.builder().s(reason).build());
                }
                item.put("reasons", AttributeValue.builder().l(reasonsList).build());
            }

            // Timestamps as ISO strings (created_at already set as part of primary key)
            if (alert.getUpdatedAt() != null) {
                item.put("updated_at", AttributeValue.builder().s(alert.getUpdatedAt().toString()).build());
            }

            // TTL for automatic cleanup (24 hours from now)
            long ttl = System.currentTimeMillis() / 1000 + (24 * 60 * 60);
            item.put("ttl", AttributeValue.builder().n(String.valueOf(ttl)).build());

            return DynamoDbWriteRequest.builder()
                    .setType(DynamoDbWriteRequestType.PUT)
                    .setItem(item)
                    .build();
        }

        private void putStringIfNotNull(Map<String, AttributeValue> item, String key, String value) {
            if (value != null) {
                item.put(key, AttributeValue.builder().s(value).build());
            }
        }
    }
}
