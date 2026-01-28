package com.fraudguard.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.LocalDateTime;
import java.util.List;

public class FraudAlert {
    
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
    private String alertType;
    
    @JsonProperty("severity")
    private String severity;
    
    @JsonProperty("riskScore")
    private Integer riskScore;
    
    @JsonProperty("confidence")
    private Double confidence;
    
    @JsonProperty("recommendedAction")
    private String recommendedAction;
    
    @JsonProperty("status")
    private String status;
    
    @JsonProperty("reasons")
    private List<String> reasons;
    
    @JsonProperty("evidences")
    private String evidences; // Can be parsed as "X evidences"
    
    @JsonProperty("createdAt")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")
    private LocalDateTime createdAt;
    
    // Default constructor
    public FraudAlert() {}
    
    // Getters and setters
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
    
    public String getAlertType() { return alertType; }
    public void setAlertType(String alertType) { this.alertType = alertType; }
    
    public String getSeverity() { return severity; }
    public void setSeverity(String severity) { this.severity = severity; }
    
    public Integer getRiskScore() { return riskScore; }
    public void setRiskScore(Integer riskScore) { this.riskScore = riskScore; }
    
    public Double getConfidence() { return confidence; }
    public void setConfidence(Double confidence) { this.confidence = confidence; }
    
    public String getRecommendedAction() { return recommendedAction; }
    public void setRecommendedAction(String recommendedAction) { this.recommendedAction = recommendedAction; }
    
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    
    public List<String> getReasons() { return reasons; }
    public void setReasons(List<String> reasons) { this.reasons = reasons; }
    
    public String getEvidences() { return evidences; }
    public void setEvidences(String evidences) { this.evidences = evidences; }
    
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
} 