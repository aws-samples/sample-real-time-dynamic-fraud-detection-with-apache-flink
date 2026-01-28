package com.example.fsi.serialization;

import com.example.fsi.model.FraudRule;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.dynamodb.source.serialization.DynamoDbStreamsDeserializationSchema;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;

import java.io.IOException;
import java.io.Serializable;
import java.util.Map;

/**
 * Deserializes DynamoDB Stream records into FraudRule objects
 */
public class FraudRuleDeserializationSchema implements DynamoDbStreamsDeserializationSchema<FraudRule>, Serializable {
    
    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(FraudRuleDeserializationSchema.class);
    private transient ObjectMapper objectMapper;

    public FraudRuleDeserializationSchema() {
        initializeObjectMapper();
    }
    
    private void initializeObjectMapper() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public FraudRule deserializeRecord(Record record) {
        if (objectMapper == null) {
            initializeObjectMapper();
        }
        try {
            // Handle different DynamoDB Stream event types
            String eventName = record.eventName().toString();
            LOG.info("Processing DynamoDB Stream event: {}", eventName);
            
            // Log what images are available
            boolean hasNewImage = record.dynamodb().newImage() != null && !record.dynamodb().newImage().isEmpty();
            boolean hasOldImage = record.dynamodb().oldImage() != null && !record.dynamodb().oldImage().isEmpty();
            LOG.info("Event has newImage: {}, hasOldImage: {}", hasNewImage, hasOldImage);

            if ("REMOVE".equals(eventName)) {
                // Handle rule deletion - try newImage first (in case of NEW_IMAGE config), then oldImage
                Map<String, AttributeValue> imageToUse = null;
                if (hasNewImage) {
                    imageToUse = record.dynamodb().newImage();
                    LOG.info("Using newImage for REMOVE event");
                } else if (hasOldImage) {
                    imageToUse = record.dynamodb().oldImage();
                    LOG.info("Using oldImage for REMOVE event");
                } else {
                    LOG.warn("REMOVE event has no image data available");
                    return null;
                }
                
                if (imageToUse.containsKey("rule_id")) {
                    FraudRule deletedRule = new FraudRule();
                    deletedRule.setRuleId(imageToUse.get("rule_id").s());
                    deletedRule.setEnabled(false); // Mark as disabled for removal
                    LOG.info("Created FraudRule for REMOVE event: {}", deletedRule.getRuleId());
                    return deletedRule;
                }
                LOG.warn("REMOVE event missing ruleId field");
                return null;
            }

            // Handle INSERT and MODIFY events
            Map<String, AttributeValue> newImage = record.dynamodb().newImage();
            if (newImage == null || newImage.isEmpty()) {
                return null;
            }

            // Convert DynamoDB AttributeValue map to FraudRule object
            FraudRule rule = new FraudRule();

            if (newImage.containsKey("rule_id")) {
                rule.setRuleId(newImage.get("rule_id").s());
            }

            if (newImage.containsKey("name")) {
                rule.setName(newImage.get("name").s());
            }

            if (newImage.containsKey("description")) {
                rule.setDescription(newImage.get("description").s());
            }

            if (newImage.containsKey("rule_type")) {
                rule.setRuleType(FraudRule.RuleType.valueOf(newImage.get("rule_type").s()));
            }

            if (newImage.containsKey("enabled")) {
                rule.setEnabled(newImage.get("enabled").bool());
            }

            if (newImage.containsKey("priority")) {
                rule.setPriority(Integer.parseInt(newImage.get("priority").n()));
            }

            if (newImage.containsKey("risk_score")) {
                rule.setRiskScore(Integer.parseInt(newImage.get("risk_score").n()));
            }

            if (newImage.containsKey("action")) {
                rule.setAction(FraudRule.RuleAction.valueOf(newImage.get("action").s()));
            }

            if (newImage.containsKey("version")) {
                rule.setVersion(Long.parseLong(newImage.get("version").n()));
            }

            // Handle complex objects like conditions and thresholds
            if (newImage.containsKey("conditions")) {
                String conditionsJson = newImage.get("conditions").s();
                try {
                    rule.setConditions(objectMapper.readValue(conditionsJson,
                        objectMapper.getTypeFactory().constructCollectionType(
                            java.util.List.class, FraudRule.RuleCondition.class)));
                } catch (Exception e) {
                    LOG.warn("Failed to parse conditions for rule {}: {}", rule.getRuleId(), e.getMessage());
                }
            }

            if (newImage.containsKey("thresholds")) {
                try {
                    AttributeValue thresholdsAttr = newImage.get("thresholds");
                    if (thresholdsAttr.m() != null) {
                        // Convert DynamoDB Map to Java Map
                        Map<String, Object> thresholdsMap = new java.util.HashMap<>();
                        for (Map.Entry<String, AttributeValue> entry : thresholdsAttr.m().entrySet()) {
                            Object value = convertAttributeValueToObject(entry.getValue());
                            thresholdsMap.put(entry.getKey(), value);
                        }
                        rule.setThresholds(thresholdsMap);
                    } else if (thresholdsAttr.s() != null) {
                        // Handle case where it's stored as JSON string
                        rule.setThresholds(objectMapper.readValue(thresholdsAttr.s(),
                            objectMapper.getTypeFactory().constructMapType(
                                java.util.Map.class, String.class, Object.class)));
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to parse thresholds for rule {}: {}", rule.getRuleId(), e.getMessage());
                }
            }

            if (newImage.containsKey("time_window")) {
                String timeWindowJson = newImage.get("time_window").s();
                try {
                    rule.setTimeWindow(objectMapper.readValue(timeWindowJson, FraudRule.TimeWindow.class));
                } catch (Exception e) {
                    LOG.warn("Failed to parse time window for rule {}: {}", rule.getRuleId(), e.getMessage());
                }
            }

            LOG.info("Deserialized fraud rule: {} (event: {})", rule.getRuleId(), eventName);
            return rule;

        } catch (Exception e) {
            LOG.error("Failed to deserialize DynamoDB record", e);
            return null;
        }
    }

    public FraudRule deserialize(Record record) {
        return deserializeRecord(record);
    }

    public void deserialize(Record record, String partitionKey, String sequenceNumber, Collector<FraudRule> collector) throws IOException {
        FraudRule rule = deserializeRecord(record);
        if (rule != null) {
            collector.collect(rule);
        }
    }

    @Override
    public TypeInformation<FraudRule> getProducedType() {
        return TypeInformation.of(FraudRule.class);
    }
    
    /**
     * Helper method to convert DynamoDB AttributeValue to Java Object
     */
    private Object convertAttributeValueToObject(AttributeValue attributeValue) {
        if (attributeValue.s() != null) {
            return attributeValue.s(); // String
        } else if (attributeValue.n() != null) {
            // Try to parse as number
            String numberStr = attributeValue.n();
            try {
                if (numberStr.contains(".")) {
                    return Double.parseDouble(numberStr);
                } else {
                    return Long.parseLong(numberStr);
                }
            } catch (NumberFormatException e) {
                return numberStr; // Return as string if parsing fails
            }
        } else if (attributeValue.bool() != null) {
            return attributeValue.bool(); // Boolean
        } else if (attributeValue.m() != null) {
            // Nested map
            Map<String, Object> nestedMap = new java.util.HashMap<>();
            for (Map.Entry<String, AttributeValue> entry : attributeValue.m().entrySet()) {
                nestedMap.put(entry.getKey(), convertAttributeValueToObject(entry.getValue()));
            }
            return nestedMap;
        } else if (attributeValue.l() != null) {
            // List
            java.util.List<Object> list = new java.util.ArrayList<>();
            for (AttributeValue item : attributeValue.l()) {
                list.add(convertAttributeValueToObject(item));
            }
            return list;
        } else if (attributeValue.nul() != null && attributeValue.nul()) {
            return null;
        }
        return attributeValue.toString(); // Fallback
    }
}