package com.fraudguard.model;

import software.amazon.awssdk.enhanced.dynamodb.mapper.annotations.*;
import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Fraud Rule entity for DynamoDB storage
 */
@DynamoDbBean
public class FraudRule {
    
    private String ruleId;
    private String name;
    private String description;
    private RuleType ruleType;
    private boolean enabled;
    private int priority;
    private List<RuleCondition> conditions;
    private Map<String, String> thresholds;
    private TimeWindow timeWindow;
    private RuleAction action;
    private int riskScore;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
    private String createdBy;
    private long version;

    // Constructors
    public FraudRule() {
        this.createdAt = LocalDateTime.now();
        this.updatedAt = LocalDateTime.now();
        this.version = 1L;
        this.enabled = true;
    }

    public FraudRule(String ruleId, String name, RuleType ruleType, boolean enabled) {
        this();
        this.ruleId = ruleId;
        this.name = name;
        this.ruleType = ruleType;
        this.enabled = enabled;
    }

    // DynamoDB Partition Key
    @DynamoDbPartitionKey
    @DynamoDbAttribute("rule_id")
    public String getRuleId() { return ruleId; }
    public void setRuleId(String ruleId) { this.ruleId = ruleId; }

    @DynamoDbAttribute("name")
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    @DynamoDbAttribute("description")
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    @DynamoDbAttribute("rule_type")
    public RuleType getRuleType() { return ruleType; }
    public void setRuleType(RuleType ruleType) { this.ruleType = ruleType; }

    @DynamoDbAttribute("enabled")
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    @DynamoDbAttribute("priority")
    public int getPriority() { return priority; }
    public void setPriority(int priority) { this.priority = priority; }

    @DynamoDbAttribute("conditions")
    public List<RuleCondition> getConditions() { return conditions; }
    public void setConditions(List<RuleCondition> conditions) { this.conditions = conditions; }

    @DynamoDbAttribute("thresholds")
    public Map<String, String> getThresholds() { return thresholds; }
    public void setThresholds(Map<String, String> thresholds) { this.thresholds = thresholds; }

    @DynamoDbAttribute("time_window")
    public TimeWindow getTimeWindow() { return timeWindow; }
    public void setTimeWindow(TimeWindow timeWindow) { this.timeWindow = timeWindow; }

    @DynamoDbAttribute("action")
    public RuleAction getAction() { return action; }
    public void setAction(RuleAction action) { this.action = action; }

    @DynamoDbAttribute("risk_score")
    public int getRiskScore() { return riskScore; }
    public void setRiskScore(int riskScore) { this.riskScore = riskScore; }

    @DynamoDbAttribute("created_at")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    @DynamoDbAttribute("updated_at")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }

    @DynamoDbAttribute("created_by")
    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }

    @DynamoDbAttribute("version")
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }

    // Update timestamp before saving
    public void updateTimestamp() {
        this.updatedAt = LocalDateTime.now();
        this.version++;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        FraudRule fraudRule = (FraudRule) o;
        return Objects.equals(ruleId, fraudRule.ruleId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ruleId);
    }

    @Override
    public String toString() {
        return "FraudRule{" +
                "ruleId='" + ruleId + '\'' +
                ", name='" + name + '\'' +
                ", ruleType=" + ruleType +
                ", enabled=" + enabled +
                ", priority=" + priority +
                ", riskScore=" + riskScore +
                '}';
    }

    // Enums and Inner Classes
    public enum RuleType {
        VELOCITY_CHECK,         // Multiple transactions in short time
        AMOUNT_THRESHOLD,       // Transaction amount exceeds limit
        LOCATION_ANOMALY,       // Transaction from unusual location
        DEVICE_ANOMALY,         // Transaction from new/unusual device
        TIME_ANOMALY,          // Transaction at unusual time
        MERCHANT_BLACKLIST,     // Transaction with blacklisted merchant
        DUPLICATE_TRANSACTION,  // Duplicate transaction detection
        SEQUENCE_ANOMALY,       // Unusual transaction sequence
        BEHAVIORAL_ANOMALY,     // Deviation from user's normal behavior
        CROSS_REFERENCE,        // Cross-reference with external data
        MACHINE_LEARNING        // ML-based anomaly detection
    }

    public enum RuleAction {
        BLOCK,          // Block the transaction
        FLAG,           // Flag for review
        ALERT,          // Send alert
        SCORE_ONLY,     // Just add to risk score
        LOG_ONLY        // Only log the event
    }

    @DynamoDbBean
    public static class RuleCondition {
        private String field;
        private Operator operator;
        private String value;
        private LogicalOperator logicalOperator;

        public RuleCondition() {}

        public RuleCondition(String field, Operator operator, String value) {
            this.field = field;
            this.operator = operator;
            this.value = value;
        }

        @DynamoDbAttribute("field")
        public String getField() { return field; }
        public void setField(String field) { this.field = field; }

        @DynamoDbAttribute("operator")
        public Operator getOperator() { return operator; }
        public void setOperator(Operator operator) { this.operator = operator; }

        @DynamoDbAttribute("value")
        public String getValue() { return value; }
        public void setValue(String value) { this.value = value; }

        @DynamoDbAttribute("logical_operator")
        public LogicalOperator getLogicalOperator() { return logicalOperator; }
        public void setLogicalOperator(LogicalOperator logicalOperator) { this.logicalOperator = logicalOperator; }

        public enum Operator {
            EQUALS, NOT_EQUALS, GREATER_THAN, LESS_THAN,
            GREATER_THAN_OR_EQUAL, LESS_THAN_OR_EQUAL,
            CONTAINS, NOT_CONTAINS, IN, NOT_IN, REGEX
        }

        public enum LogicalOperator {
            AND, OR
        }
    }

    @DynamoDbBean
    public static class TimeWindow {
        private long duration;
        private TimeUnit unit;

        public TimeWindow() {}

        public TimeWindow(long duration, TimeUnit unit) {
            this.duration = duration;
            this.unit = unit;
        }

        @DynamoDbAttribute("duration")
        public long getDuration() { return duration; }
        public void setDuration(long duration) { this.duration = duration; }

        @DynamoDbAttribute("unit")
        public TimeUnit getUnit() { return unit; }
        public void setUnit(TimeUnit unit) { this.unit = unit; }

        public enum TimeUnit {
            SECONDS, MINUTES, HOURS, DAYS
        }
    }
} 