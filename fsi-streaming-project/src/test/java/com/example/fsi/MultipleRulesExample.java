package com.example.fsi;

import com.example.fsi.model.FraudAlert;
import com.example.fsi.model.FraudRule;
import com.example.fsi.model.Transaction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.*;

/**
 * Example demonstrating how multiple fraud detection rules of different types
 * can work together to evaluate the same transaction and generate multiple alerts.
 * 
 * This answers the question: "Is it possible to have multiple rules of different types and evaluate all?"
 * Answer: YES! The system evaluates ALL active rules against EVERY transaction.
 */
public class MultipleRulesExample {

    @Test
    @DisplayName("Comprehensive Example: Multiple Rules Working Together")
    void demonstrateMultipleRulesWorkingTogether() {
        
        System.out.println("\n=== MULTIPLE FRAUD RULES DEMONSTRATION ===");
        
        // 1. CREATE MULTIPLE DIFFERENT RULE TYPES
        System.out.println("\n📋 Setting up different rule types:");
        
        // Amount threshold rule
        FraudRule amountRule = createAmountThresholdRule("AMOUNT_001", 1000.0, 85);
        System.out.println("✓ Amount Threshold Rule: Block transactions > $1,000");
        
        // Location anomaly rule
        FraudRule locationRule = createLocationAnomalyRule("LOCATION_001", 70);
        System.out.println("✓ Location Anomaly Rule: Flag location changes");
        
        // Velocity rule
        FraudRule velocityRule = createVelocityRule("VELOCITY_001", 2, 80);
        System.out.println("✓ Velocity Rule: Alert on >2 transactions/hour");
        
        // Time anomaly rule
        FraudRule timeRule = createTimeAnomalyRule("TIME_001", 60);
        System.out.println("✓ Time Anomaly Rule: Flag unusual transaction times");
        
        // Duplicate transaction rule
        FraudRule duplicateRule = createDuplicateTransactionRule("DUPLICATE_001", 90);
        System.out.println("✓ Duplicate Rule: Block duplicate transactions");
        
        // 2. CREATE A SUSPICIOUS TRANSACTION THAT VIOLATES MULTIPLE RULES
        System.out.println("\n💳 Creating suspicious transaction:");
        Transaction suspiciousTransaction = createSuspiciousTransaction();
        System.out.println("Transaction Details:");
        System.out.println("  - Amount: $" + suspiciousTransaction.getAmount());
        System.out.println("  - User: " + suspiciousTransaction.getUserId());
        System.out.println("  - Location: " + suspiciousTransaction.getLocation());
        System.out.println("  - Unusual Time: " + suspiciousTransaction.getUnusualTime());
        
        // 3. SIMULATE RULE EVALUATION (showing the concept)
        System.out.println("\n🔍 Evaluating transaction against ALL rules:");
        
        List<FraudAlert> generatedAlerts = new ArrayList<>();
        
        // In the real system, this loop happens in DynamicFraudDetectionProcess.processElement()
        List<FraudRule> allRules = Arrays.asList(amountRule, locationRule, velocityRule, timeRule, duplicateRule);
        
        for (FraudRule rule : allRules) {
            if (rule.isEnabled()) {
                FraudAlert alert = simulateRuleEvaluation(suspiciousTransaction, rule);
                if (alert != null) {
                    generatedAlerts.add(alert);
                    System.out.println("  🚨 " + rule.getRuleType() + " violation detected! Risk Score: " + alert.getRiskScore());
                } else {
                    System.out.println("  ✅ " + rule.getRuleType() + " - No violation");
                }
            }
        }
        
        // 4. SHOW RESULTS
        System.out.println("\n📊 RESULTS:");
        System.out.println("Total alerts generated: " + generatedAlerts.size());
        System.out.println("\nAlert Details:");
        
        for (FraudAlert alert : generatedAlerts) {
            System.out.println("┌─ Alert ID: " + alert.getAlertId());
            System.out.println("├─ Rule Type: " + alert.getAlertType());
            System.out.println("├─ Risk Score: " + alert.getRiskScore());
            System.out.println("├─ Severity: " + alert.getSeverity());
            System.out.println("├─ Action: " + alert.getRecommendedAction());
            System.out.println("└─ Reason: " + alert.getReasons().get(0));
            System.out.println();
        }
        
        // 5. DEMONSTRATE DIFFERENT SCENARIOS
        System.out.println("\n🎯 SCENARIO EXAMPLES:");
        
        // Scenario 1: Normal transaction (should pass all rules)
        Transaction normalTransaction = createNormalTransaction();
        System.out.println("\nScenario 1 - Normal Transaction ($250, same location):");
        int normalAlerts = countAlertsForTransaction(normalTransaction, allRules);
        System.out.println("  Result: " + normalAlerts + " alerts (Expected: 0)");
        
        // Scenario 2: High amount only
        Transaction highAmountTransaction = createHighAmountTransaction();
        System.out.println("\nScenario 2 - High Amount Transaction ($5,000, normal conditions):");
        int highAmountAlerts = countAlertsForTransaction(highAmountTransaction, allRules);
        System.out.println("  Result: " + highAmountAlerts + " alerts (Expected: 1 - Amount Threshold)");
        
        // Scenario 3: Multiple violations
        System.out.println("\nScenario 3 - Multiple Violations (shown above):");
        System.out.println("  Result: " + generatedAlerts.size() + " alerts (Expected: Multiple types)");
        
        // 6. SHOW RULE TYPES THAT CAN BE COMBINED
        System.out.println("\n📋 AVAILABLE RULE TYPES FOR COMBINATION:");
        System.out.println("✓ AMOUNT_THRESHOLD - Monetary limits (instant)");
        System.out.println("✓ VELOCITY_CHECK - Transaction frequency (windowed)");
        System.out.println("✓ LOCATION_ANOMALY - Geographic patterns (instant)");
        System.out.println("✓ TIME_ANOMALY - Temporal patterns (instant)");
        System.out.println("✓ DUPLICATE_TRANSACTION - Duplicate detection (instant)");
        
        System.out.println("\n✅ CONCLUSION: YES, you can have multiple rules of different types!");
        System.out.println("   The system evaluates ALL active rules against EVERY transaction.");
        System.out.println("   Each rule that detects a violation generates its own alert.");
        System.out.println("   This enables comprehensive, multi-layered fraud detection.\n");
    }
    
    // Helper method to simulate rule evaluation
    private FraudAlert simulateRuleEvaluation(Transaction transaction, FraudRule rule) {
        switch (rule.getRuleType()) {
            case AMOUNT_THRESHOLD:
                double threshold = (Double) rule.getThresholds().get("maxAmount");
                if (transaction.getAmount().doubleValue() > threshold) {
                    return createAlert(transaction, rule, "Amount exceeds threshold");
                }
                break;
                
            case LOCATION_ANOMALY:
                // Simulate location check (in real system this uses transaction history)
                if ("Suspicious Location".equals(transaction.getLocation())) {
                    return createAlert(transaction, rule, "Unusual location detected");
                }
                break;
                
            case TIME_ANOMALY:
                if (transaction.getUnusualTime() != null && transaction.getUnusualTime()) {
                    return createAlert(transaction, rule, "Unusual time pattern");
                }
                break;
                
            case VELOCITY_CHECK:
                // Simulate velocity check (in real system this uses windowed state)
                if ("HIGH_FREQUENCY_USER".equals(transaction.getUserId())) {
                    return createAlert(transaction, rule, "High transaction frequency");
                }
                break;
                
            case DUPLICATE_TRANSACTION:
                // Simulate duplicate check
                if (transaction.getTransactionId().contains("DUPLICATE")) {
                    return createAlert(transaction, rule, "Potential duplicate transaction");
                }
                break;
        }
        return null;
    }
    
    private int countAlertsForTransaction(Transaction transaction, List<FraudRule> rules) {
        int count = 0;
        for (FraudRule rule : rules) {
            if (simulateRuleEvaluation(transaction, rule) != null) {
                count++;
            }
        }
        return count;
    }
    
    private FraudAlert createAlert(Transaction transaction, FraudRule rule, String reason) {
        FraudAlert alert = new FraudAlert();
        alert.setAlertId("ALERT-" + rule.getRuleType() + "-" + System.currentTimeMillis());
        alert.setTransactionId(transaction.getTransactionId());
        alert.setUserId(transaction.getUserId());
        alert.setRuleId(rule.getRuleId());
        alert.setRuleName(rule.getName());
        alert.setAlertType(mapRuleTypeToAlertType(rule.getRuleType()));
        alert.setRiskScore(rule.getRiskScore());
        alert.setSeverity(mapRiskScoreToSeverity(rule.getRiskScore()));
        alert.setReasons(Arrays.asList(reason));
        alert.setRecommendedAction(mapRuleActionToRecommendedAction(rule.getAction()));
        alert.setCreatedAt(LocalDateTime.now());
        return alert;
    }
    
    // Test data creation methods
    private Transaction createSuspiciousTransaction() {
        Transaction transaction = new Transaction("SUSPICIOUS_TXN_001", "HIGH_FREQUENCY_USER", BigDecimal.valueOf(2500.0));
        transaction.setTimestamp(LocalDateTime.now());
        transaction.setLocation("Suspicious Location");
        transaction.setUnusualTime(true);
        transaction.setMerchantId("MERCHANT_001");
        transaction.setChannel(Transaction.Channel.ONLINE);
        return transaction;
    }
    
    private Transaction createNormalTransaction() {
        Transaction transaction = new Transaction("NORMAL_TXN_001", "NORMAL_USER", BigDecimal.valueOf(250.0));
        transaction.setTimestamp(LocalDateTime.now());
        transaction.setLocation("Normal Location");
        transaction.setUnusualTime(false);
        transaction.setMerchantId("MERCHANT_001");
        transaction.setChannel(Transaction.Channel.MOBILE_APP);
        return transaction;
    }
    
    private Transaction createHighAmountTransaction() {
        Transaction transaction = new Transaction("HIGH_AMT_TXN_001", "NORMAL_USER", BigDecimal.valueOf(5000.0));
        transaction.setTimestamp(LocalDateTime.now());
        transaction.setLocation("Normal Location");
        transaction.setUnusualTime(false);
        transaction.setMerchantId("MERCHANT_001");
        transaction.setChannel(Transaction.Channel.POS);
        return transaction;
    }
    
    // Rule creation methods
    private FraudRule createAmountThresholdRule(String ruleId, double maxAmount, int riskScore) {
        FraudRule rule = new FraudRule(ruleId, "Amount Threshold Rule", FraudRule.RuleType.AMOUNT_THRESHOLD, true);
        rule.setRiskScore(riskScore);
        rule.setAction(FraudRule.RuleAction.BLOCK);
        
        Map<String, Object> thresholds = new HashMap<>();
        thresholds.put("maxAmount", maxAmount);
        rule.setThresholds(thresholds);
        
        return rule;
    }
    
    private FraudRule createLocationAnomalyRule(String ruleId, int riskScore) {
        FraudRule rule = new FraudRule(ruleId, "Location Anomaly Rule", FraudRule.RuleType.LOCATION_ANOMALY, true);
        rule.setRiskScore(riskScore);
        rule.setAction(FraudRule.RuleAction.ALERT);
        return rule;
    }
    
    private FraudRule createVelocityRule(String ruleId, int maxTransactions, int riskScore) {
        FraudRule rule = new FraudRule(ruleId, "Velocity Rule", FraudRule.RuleType.VELOCITY_CHECK, true);
        rule.setRiskScore(riskScore);
        rule.setAction(FraudRule.RuleAction.ALERT);
        
        Map<String, Object> thresholds = new HashMap<>();
        thresholds.put("maxTransactionsPerHour", maxTransactions);
        rule.setThresholds(thresholds);
        
        return rule;
    }
    
    private FraudRule createTimeAnomalyRule(String ruleId, int riskScore) {
        FraudRule rule = new FraudRule(ruleId, "Time Anomaly Rule", FraudRule.RuleType.TIME_ANOMALY, true);
        rule.setRiskScore(riskScore);
        rule.setAction(FraudRule.RuleAction.FLAG);
        return rule;
    }
    
    private FraudRule createDuplicateTransactionRule(String ruleId, int riskScore) {
        FraudRule rule = new FraudRule(ruleId, "Duplicate Transaction Rule", FraudRule.RuleType.DUPLICATE_TRANSACTION, true);
        rule.setRiskScore(riskScore);
        rule.setAction(FraudRule.RuleAction.BLOCK);
        return rule;
    }
    
    // Mapping helper methods
    private FraudAlert.AlertType mapRuleTypeToAlertType(FraudRule.RuleType ruleType) {
        switch (ruleType) {
            case AMOUNT_THRESHOLD: return FraudAlert.AlertType.AMOUNT_THRESHOLD_EXCEEDED;
            case LOCATION_ANOMALY: return FraudAlert.AlertType.LOCATION_ANOMALY;
            case TIME_ANOMALY: return FraudAlert.AlertType.TIME_ANOMALY;
            case VELOCITY_CHECK: return FraudAlert.AlertType.VELOCITY_EXCEEDED;
            case DUPLICATE_TRANSACTION: return FraudAlert.AlertType.DUPLICATE_TRANSACTION;
            default: return FraudAlert.AlertType.SUSPICIOUS_ACTIVITY;
        }
    }
    
    private FraudAlert.Severity mapRiskScoreToSeverity(int riskScore) {
        if (riskScore >= 80) return FraudAlert.Severity.CRITICAL;
        else if (riskScore >= 60) return FraudAlert.Severity.HIGH;
        else if (riskScore >= 40) return FraudAlert.Severity.MEDIUM;
        else return FraudAlert.Severity.LOW;
    }
    
    private FraudAlert.RecommendedAction mapRuleActionToRecommendedAction(FraudRule.RuleAction ruleAction) {
        if (ruleAction == null) return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW;
        
        switch (ruleAction) {
            case BLOCK: return FraudAlert.RecommendedAction.BLOCK_TRANSACTION;
            case FLAG: return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW;
            case ALERT: return FraudAlert.RecommendedAction.CONTACT_CUSTOMER;
            default: return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW;
        }
    }
} 