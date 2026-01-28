package com.example.fsi.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;

/**
 * Represents a fraud alert generated when suspicious activity is detected
 */
public class FraudAlert implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    @JsonProperty("alertId")
    private String alertId;
    
    @JsonProperty("transactionId")
    private String transactionId;
    
    @JsonProperty("userId")
    private String userId;
    
    @JsonProperty("ruleId")
    private String ruleId;
    
    @JsonProperty("ruleName")
    private String ruleName;
    
    @JsonProperty("alertType")
    private AlertType alertType;
    
    @JsonProperty("severity")
    private Severity severity;
    
    @JsonProperty("riskScore")
    private int riskScore;
    
    @JsonProperty("confidence")
    private double confidence;
    
    @JsonProperty("reasons")
    private List<String> reasons;
    
    @JsonProperty("evidences")
    private List<Evidence> evidences;
    
    @JsonProperty("transaction")
    private Transaction transaction;
    
    @JsonProperty("status")
    private AlertStatus status;
    
    @JsonProperty("assignedTo")
    private String assignedTo;
    
    @JsonProperty("resolution")
    private String resolution;
    
    @JsonProperty("createdAt")
    private LocalDateTime createdAt;
    
    @JsonProperty("updatedAt")
    private LocalDateTime updatedAt;
    
    @JsonProperty("resolvedAt")
    private LocalDateTime resolvedAt;

    @JsonProperty("recommendedAction")
    private RecommendedAction recommendedAction;

    // Constructors
    public FraudAlert() {
        this.createdAt = LocalDateTime.now();
        this.status = AlertStatus.OPEN;
    }

    public FraudAlert(String alertId, String transactionId, String ruleId, AlertType alertType) {
        this();
        this.alertId = alertId;
        this.transactionId = transactionId;
        this.ruleId = ruleId;
        this.alertType = alertType;
    }

    // Getters and Setters
    public String getAlertId() { return alertId; }
    public void setAlertId(String alertId) { this.alertId = alertId; }

    public String getTransactionId() { return transactionId; }
    public void setTransactionId(String transactionId) { this.transactionId = transactionId; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getRuleId() { return ruleId; }
    public void setRuleId(String ruleId) { this.ruleId = ruleId; }

    public String getRuleName() { return ruleName; }
    public void setRuleName(String ruleName) { this.ruleName = ruleName; }

    public AlertType getAlertType() { return alertType; }
    public void setAlertType(AlertType alertType) { this.alertType = alertType; }

    public Severity getSeverity() { return severity; }
    public void setSeverity(Severity severity) { this.severity = severity; }

    public int getRiskScore() { return riskScore; }
    public void setRiskScore(int riskScore) { this.riskScore = riskScore; }

    public double getConfidence() { return confidence; }
    public void setConfidence(double confidence) { this.confidence = confidence; }

    public List<String> getReasons() { return reasons; }
    public void setReasons(List<String> reasons) { this.reasons = reasons; }

    public List<Evidence> getEvidences() { return evidences; }
    public void setEvidences(List<Evidence> evidences) { this.evidences = evidences; }

    public Transaction getTransaction() { return transaction; }
    public void setTransaction(Transaction transaction) { this.transaction = transaction; }

    public AlertStatus getStatus() { return status; }
    public void setStatus(AlertStatus status) { this.status = status; }

    public String getAssignedTo() { return assignedTo; }
    public void setAssignedTo(String assignedTo) { this.assignedTo = assignedTo; }

    public String getResolution() { return resolution; }
    public void setResolution(String resolution) { this.resolution = resolution; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }

    public LocalDateTime getResolvedAt() { return resolvedAt; }
    public void setResolvedAt(LocalDateTime resolvedAt) { this.resolvedAt = resolvedAt; }

    public RecommendedAction getRecommendedAction() { return recommendedAction; }
    public void setRecommendedAction(RecommendedAction recommendedAction) { this.recommendedAction = recommendedAction; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        FraudAlert that = (FraudAlert) o;
        return Objects.equals(alertId, that.alertId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(alertId);
    }

    @Override
    public String toString() {
        return "FraudAlert{" +
                "alertId='" + alertId + '\'' +
                ", transactionId='" + transactionId + '\'' +
                ", userId='" + userId + '\'' +
                ", ruleId='" + ruleId + '\'' +
                ", ruleName='" + ruleName + '\'' +
                ", alertType=" + alertType +
                ", severity=" + severity +
                ", riskScore=" + riskScore +
                ", confidence=" + confidence +
                ", recommendedAction=" + recommendedAction +
                ", status=" + status +
                ", reasons=" + reasons +
                ", evidences=" + (evidences != null ? evidences.size() + " evidences" : "no evidences") +
                ", createdAt=" + createdAt +
                '}';
    }

    /**
     * Converts the FraudAlert to a consistent JSON format for Kafka messaging
     */
    public String toJson() {
        StringBuilder json = new StringBuilder();
        json.append("{");
        json.append("\"alertId\":\"").append(alertId != null ? alertId : "").append("\",");
        json.append("\"transactionId\":\"").append(transactionId != null ? transactionId : "").append("\",");
        json.append("\"userId\":\"").append(userId != null ? userId : "").append("\",");
        json.append("\"ruleId\":\"").append(ruleId != null ? ruleId : "").append("\",");
        json.append("\"ruleName\":\"").append(ruleName != null ? escapeJson(ruleName) : "").append("\",");
        json.append("\"alertType\":\"").append(alertType != null ? alertType : "").append("\",");
        json.append("\"severity\":\"").append(severity != null ? severity : "").append("\",");
        json.append("\"riskScore\":").append(riskScore).append(",");
        json.append("\"confidence\":").append(confidence).append(",");
        json.append("\"recommendedAction\":\"").append(recommendedAction != null ? recommendedAction : "").append("\",");
        json.append("\"status\":\"").append(status != null ? status : "").append("\",");
        json.append("\"timestamp\":\"").append(createdAt != null ? createdAt : "").append("\",");
        
        // Serialize reasons array
        json.append("\"reasons\":[");
        if (reasons != null && !reasons.isEmpty()) {
            for (int i = 0; i < reasons.size(); i++) {
                if (i > 0) json.append(",");
                json.append("\"").append(escapeJson(reasons.get(i))).append("\"");
            }
        }
        json.append("],");
        
        // Add evidence count
        json.append("\"evidenceCount\":").append(evidences != null ? evidences.size() : 0).append(",");
        
        // Add detection metadata
        json.append("\"detectionMethod\":\"").append(alertId != null && alertId.startsWith("DYNAMIC-") ? "Dynamic Windowing" : "Instant Rule Evaluation").append("\"");
        
        json.append("}");
        return json.toString();
    }
    
    /**
     * Helper method to escape JSON strings
     */
    private String escapeJson(String input) {
        if (input == null) return "";
        return input.replace("\\", "\\\\")
                   .replace("\"", "\\\"")
                   .replace("\n", "\\n")
                   .replace("\r", "\\r")
                   .replace("\t", "\\t");
    }

    // Enums and Inner Classes
    public enum AlertType {
        TRANSACTION_BLOCKED,
        SUSPICIOUS_ACTIVITY,
        VELOCITY_EXCEEDED,
        AMOUNT_THRESHOLD_EXCEEDED,
        LOCATION_ANOMALY,
        TIME_ANOMALY,
        BEHAVIORAL_ANOMALY,
        DUPLICATE_TRANSACTION
    }

    public enum Severity {
        LOW(1), MEDIUM(2), HIGH(3), CRITICAL(4);
        
        private final int level;
        
        Severity(int level) {
            this.level = level;
        }
        
        public int getLevel() {
            return level;
        }
    }

    public enum AlertStatus {
        OPEN, IN_PROGRESS, RESOLVED, FALSE_POSITIVE, ESCALATED
    }

    public enum RecommendedAction {
        BLOCK_TRANSACTION("Block the transaction immediately"),
        HOLD_FOR_REVIEW("Hold transaction for manual review"),
        REQUIRE_2FA("Require additional authentication"),
        CONTACT_CUSTOMER("Contact customer for verification"),
        MONITOR_ACTIVITY("Monitor future activity closely"),
        FREEZE_ACCOUNT("Temporarily freeze the account"),
        ALLOW_WITH_WARNING("Allow transaction but flag account"),
        ESCALATE_TO_SPECIALIST("Escalate to fraud specialist"),
        AUTO_DECLINE("Automatically decline transaction"),
        REQUEST_IDENTITY_VERIFICATION("Request identity verification");
        
        private final String description;
        
        RecommendedAction(String description) {
            this.description = description;
        }
        
        public String getDescription() {
            return description;
        }
    }

    public static class Evidence implements Serializable {
        private static final long serialVersionUID = 1L;
        
        @JsonProperty("type")
        private String type;
        
        @JsonProperty("description")
        private String description;
        
        @JsonProperty("value")
        private Object value;
        
        @JsonProperty("weight")
        private double weight;

        public Evidence() {}

        public Evidence(String type, String description, Object value, double weight) {
            this.type = type;
            this.description = description;
            this.value = value;
            this.weight = weight;
        }

        // Getters and Setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public String getDescription() { return description; }
        public void setDescription(String description) { this.description = description; }

        public Object getValue() { return value; }
        public void setValue(Object value) { this.value = value; }

        public double getWeight() { return weight; }
        public void setWeight(double weight) { this.weight = weight; }

        @Override
        public String toString() {
            return "Evidence{" +
                    "type='" + type + '\'' +
                    ", description='" + description + '\'' +
                    ", value=" + value +
                    ", weight=" + weight +
                    '}';
        }
    }
} 