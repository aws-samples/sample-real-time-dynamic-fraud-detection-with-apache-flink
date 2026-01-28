package com.example.fsi.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Represents a fraud detection rule that can be dynamically updated
 */
public class FraudRule implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    @JsonProperty("ruleId")
    private String ruleId;
    
    @JsonProperty("name")
    private String name;
    
    @JsonProperty("description")
    private String description;
    
    @JsonProperty("ruleType")
    private RuleType ruleType;
    
    @JsonProperty("enabled")
    private boolean enabled;
    
    @JsonProperty("priority")
    private int priority;
    
    @JsonProperty("conditions")
    private List<RuleCondition> conditions;
    
    @JsonProperty("thresholds")
    private Map<String, Object> thresholds;
    
    @JsonProperty("timeWindow")
    private TimeWindow timeWindow;
    
    @JsonProperty("action")
    private RuleAction action;
    
    @JsonProperty("riskScore")
    private int riskScore;
    
    @JsonProperty("createdAt")
    private LocalDateTime createdAt;
    
    @JsonProperty("updatedAt")
    private LocalDateTime updatedAt;
    
    @JsonProperty("createdBy")
    private String createdBy;
    
    @JsonProperty("version")
    private long version;

    // Constructors
    public FraudRule() {
        this.createdAt = LocalDateTime.now();
        this.version = 1L;
    }

    public FraudRule(String ruleId, String name, RuleType ruleType, boolean enabled) {
        this();
        this.ruleId = ruleId;
        this.name = name;
        this.ruleType = ruleType;
        this.enabled = enabled;
    }

    // Getters and Setters
    public String getRuleId() { return ruleId; }
    public void setRuleId(String ruleId) { this.ruleId = ruleId; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public RuleType getRuleType() { return ruleType; }
    public void setRuleType(RuleType ruleType) { this.ruleType = ruleType; }

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public int getPriority() { return priority; }
    public void setPriority(int priority) { this.priority = priority; }

    public List<RuleCondition> getConditions() { return conditions; }
    public void setConditions(List<RuleCondition> conditions) { this.conditions = conditions; }

    public Map<String, Object> getThresholds() { return thresholds; }
    public void setThresholds(Map<String, Object> thresholds) { this.thresholds = thresholds; }

    public TimeWindow getTimeWindow() { return timeWindow; }
    public void setTimeWindow(TimeWindow timeWindow) { this.timeWindow = timeWindow; }

    public RuleAction getAction() { return action; }
    public void setAction(RuleAction action) { this.action = action; }

    public int getRiskScore() { return riskScore; }
    public void setRiskScore(int riskScore) { this.riskScore = riskScore; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }

    public String getCreatedBy() { return createdBy; }
    public void setCreatedBy(String createdBy) { this.createdBy = createdBy; }

    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }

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
                ", description='" + description + '\'' +
                ", ruleType=" + ruleType +
                ", enabled=" + enabled +
                ", priority=" + priority +
                ", action=" + action +
                ", riskScore=" + riskScore +
                ", thresholds=" + thresholds +
                ", timeWindow=" + timeWindow +
                ", conditions=" + conditions +
                ", createdAt=" + createdAt +
                ", updatedAt=" + updatedAt +
                ", createdBy='" + createdBy + '\'' +
                ", version=" + version +
                '}';
    }

    // Enums and Inner Classes
    public enum RuleType {
        VELOCITY_CHECK,         // Multiple transactions in short time (windowed)
        AMOUNT_THRESHOLD,       // Transaction amount exceeds limit (instant)
        LOCATION_ANOMALY,       // Transaction from unusual/blocked location (instant)
        TIME_ANOMALY,           // Transaction at unusual time (instant)
        DUPLICATE_TRANSACTION   // Duplicate transaction detection (instant)
    }

    public enum RuleAction {
        BLOCK,          // Block the transaction
        FLAG,           // Flag for review
        ALERT,          // Send alert
        SCORE_ONLY,     // Just add to risk score
        LOG_ONLY        // Only log the event
    }

    public static class RuleCondition implements Serializable {
        private static final long serialVersionUID = 1L;
        
        @JsonProperty("field")
        private String field;
        
        @JsonProperty("operator")
        private Operator operator;
        
        @JsonProperty("value")
        private Object value;
        
        @JsonProperty("logicalOperator")
        private LogicalOperator logicalOperator;

        public RuleCondition() {}

        public RuleCondition(String field, Operator operator, Object value) {
            this.field = field;
            this.operator = operator;
            this.value = value;
        }

        // Getters and Setters
        public String getField() { return field; }
        public void setField(String field) { this.field = field; }

        public Operator getOperator() { return operator; }
        public void setOperator(Operator operator) { this.operator = operator; }

        public Object getValue() { return value; }
        public void setValue(Object value) { this.value = value; }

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

    public static class TimeWindow implements Serializable {
        private static final long serialVersionUID = 1L;
        
        @JsonProperty("duration")
        private long duration;
        
        @JsonProperty("unit")
        private TimeUnit unit;

        public TimeWindow() {}

        public TimeWindow(long duration, TimeUnit unit) {
            this.duration = duration;
            this.unit = unit;
        }

        public long getDuration() { return duration; }
        public void setDuration(long duration) { this.duration = duration; }

        public TimeUnit getUnit() { return unit; }
        public void setUnit(TimeUnit unit) { this.unit = unit; }

        public enum TimeUnit {
            SECONDS, MINUTES, HOURS, DAYS
        }
    }
} 