package com.example.fsi.operators;

import com.example.fsi.model.FraudAlert;
import com.example.fsi.model.FraudRule;
import com.example.fsi.model.Transaction;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Dynamic fraud detection using broadcast state pattern.
 * Maintains active rules in broadcast state and evaluates each transaction against all rules.
 */
public class DynamicFraudDetectionProcess extends KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert> implements Serializable {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DynamicFraudDetectionProcess.class);

    // Broadcast state descriptor for active rules
    public static final MapStateDescriptor<String, FraudRule> RULES_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("fraud-rules", String.class, FraudRule.class);

    // Per-key state for transaction history and aggregations
    private transient ValueState<Map<String, Object>> transactionHistoryState;

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        
        // Initialize per-key state for transaction history using simpler approach
        ValueStateDescriptor<Map<String, Object>> historyDescriptor = new ValueStateDescriptor<>(
                "transaction-history",
                (Class<Map<String, Object>>) (Class<?>) Map.class
        );
        transactionHistoryState = getRuntimeContext().getState(historyDescriptor);
    }

    @Override
    public void processElement(Transaction transaction, KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert>.ReadOnlyContext ctx, Collector<FraudAlert> out) throws Exception {
        LOG.debug("Processing transaction: {} for user: {}", transaction.getTransactionId(), transaction.getUserId());

        // Get all active rules from broadcast state
        ReadOnlyBroadcastState<String, FraudRule> rulesState = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR);
        
        // Check if we have any rules
        boolean hasRules = false;
        for (Map.Entry<String, FraudRule> entry : rulesState.immutableEntries()) {
            hasRules = true;
            break;
        }
        if (!hasRules) {
            LOG.debug("No active fraud rules found");
            return;
        }

        // Evaluate transaction against each active rule
        for (Map.Entry<String, FraudRule> ruleEntry : rulesState.immutableEntries()) {
            FraudRule rule = ruleEntry.getValue();
            
            // Skip disabled rules
            if (!rule.isEnabled()) {
                continue;
            }

            LOG.debug("Evaluating transaction {} against rule: {}", transaction.getTransactionId(), rule.getRuleId());
            
            try {
                FraudAlert alert = evaluateRule(transaction, rule, ctx);
                if (alert != null) {
                    LOG.info("Fraud detected! Rule: {}, Transaction: {}, Risk Score: {}", 
                            rule.getRuleId(), transaction.getTransactionId(), alert.getRiskScore());
                    out.collect(alert);
                }
            } catch (Exception e) {
                LOG.error("Error evaluating rule {} for transaction {}: {}", 
                        rule.getRuleId(), transaction.getTransactionId(), e.getMessage(), e);
            }
        }
    }

    @Override
    public void processBroadcastElement(FraudRule rule, KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert>.Context ctx, Collector<FraudAlert> out) throws Exception {
        LOG.info("Processing rule update: {} (enabled: {})", rule.getRuleId(), rule.isEnabled());

        BroadcastState<String, FraudRule> rulesState = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR);
        
        if (rule.isEnabled()) {
            // Add or update rule
            rulesState.put(rule.getRuleId(), rule);
            LOG.info("Added/Updated rule: {} - {}", rule.getRuleId(), rule.getName());
        } else {
            // Remove rule (when deleted or disabled)
            rulesState.remove(rule.getRuleId());
            LOG.info("Removed rule: {} (disabled or deleted)", rule.getRuleId());
        }
        
        // Log current active rules count
        int activeRules = 0;
        for (Map.Entry<String, FraudRule> entry : rulesState.immutableEntries()) {
            if (entry.getValue().isEnabled()) {
                activeRules++;
            }
        }
        LOG.info("Active rules count: {}", activeRules);
    }

    /**
     * Evaluate a single rule against a transaction
     * Note: VELOCITY_CHECK and BEHAVIORAL_ANOMALY are handled by WindowedFraudDetection
     */
    private FraudAlert evaluateRule(Transaction transaction, FraudRule rule, KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert>.ReadOnlyContext ctx) throws Exception {
        
        // Get transaction history for this user (per-key state)
        Map<String, Object> history = transactionHistoryState.value();
        if (history == null) {
            history = new HashMap<>();
        }

        switch (rule.getRuleType()) {
            case AMOUNT_THRESHOLD:
                return evaluateAmountThresholdRule(transaction, rule);
            case LOCATION_ANOMALY:
                return evaluateGeographicAnomalyRule(transaction, rule, history);
            case TIME_ANOMALY:
                return evaluateTimePatternRule(transaction, rule, history);
            case DUPLICATE_TRANSACTION:
                return evaluateDuplicateTransactionRule(transaction, rule, history);
            case VELOCITY_CHECK:
                // Handled by WindowedFraudDetection operator
                return null;
            default:
                LOG.warn("Unknown rule type: {} for rule: {}", rule.getRuleType(), rule.getRuleId());
                return null;
        }
    }

    private FraudAlert evaluateAmountThresholdRule(Transaction transaction, FraudRule rule) {
        Map<String, Object> thresholds = rule.getThresholds();
        if (thresholds == null || !thresholds.containsKey("maxAmount")) {
            return null;
        }

        double maxAmount = parseDouble(thresholds.get("maxAmount"));
        if (maxAmount == -1) {
            LOG.warn("Invalid maxAmount threshold for rule {}: {}", rule.getRuleId(), thresholds.get("maxAmount"));
            return null;
        }
        
        if (transaction.getAmount().compareTo(BigDecimal.valueOf(maxAmount)) > 0) {
            return createFraudAlert(transaction, rule, 
                    String.format("AMOUNT_THRESHOLD: Transaction amount %s exceeds threshold %.2f", 
                            transaction.getAmount(), maxAmount),
                    createEvidence("amount_violation", 
                            String.format("Transaction amount %s exceeds configured threshold", transaction.getAmount()),
                            transaction.getAmount(), 0.9),
                    createEvidence("threshold_exceeded", 
                            String.format("Configured threshold: %.2f", maxAmount),
                            maxAmount, 0.8));
        }
        return null;
    }

    private FraudAlert evaluateVelocityRule(Transaction transaction, FraudRule rule, 
                                          Map<String, Object> history, KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert>.ReadOnlyContext ctx) throws Exception {
        // Implement velocity checking logic
        // This would check transaction count/amount within time window
        
        Map<String, Object> thresholds = rule.getThresholds();
        if (thresholds == null) return null;

        // Example: Check transaction count in last hour
        String velocityKey = "velocity_" + rule.getRuleId();
        long currentTime = ctx.timestamp();
        
        // Update transaction history
        history.put("lastTransactionTime", currentTime);
        history.put("lastTransactionAmount", transaction.getAmount());
        try { transactionHistoryState.update(history); } catch (Exception e) { }

        // For now, simple implementation - in real scenario you'd maintain time windows
        return null;
    }

    private FraudAlert evaluateGeographicAnomalyRule(Transaction transaction, FraudRule rule, Map<String, Object> history) {
        Map<String, Object> thresholds = rule.getThresholds();
        
        // Get allowed locations from thresholds (if specified)
        String currentLocation = transaction.getLocation();
        String lastLocation = (String) history.get("lastLocation");
        
        // Check if location is in blocked list
        if (thresholds != null && thresholds.containsKey("blockedLocations")) {
            Object blocked = thresholds.get("blockedLocations");
            if (blocked instanceof String && ((String) blocked).contains(currentLocation)) {
                history.put("lastLocation", currentLocation);
                try { transactionHistoryState.update(history); } catch (Exception e) { }
                return createFraudAlert(transaction, rule, 
                        String.format("LOCATION_ANOMALY: Transaction from blocked location: %s", currentLocation),
                        createEvidence("blocked_location", "Transaction from a blocked location", currentLocation, 0.9));
            }
        }
        
        // Check for location change (simple anomaly)
        if (lastLocation != null && !currentLocation.equals(lastLocation)) {
            history.put("lastLocation", currentLocation);
            try { transactionHistoryState.update(history); } catch (Exception e) { }
            return createFraudAlert(transaction, rule, 
                    String.format("LOCATION_ANOMALY: Location changed from %s to %s", lastLocation, currentLocation),
                    createEvidence("location_change", "Transaction from different location", 
                            String.format("%s → %s", lastLocation, currentLocation), 0.7));
        }
        
        history.put("lastLocation", currentLocation);
        try { transactionHistoryState.update(history); } catch (Exception e) { }
        return null;
    }

    private FraudAlert evaluateTimePatternRule(Transaction transaction, FraudRule rule, Map<String, Object> history) {
        Map<String, Object> thresholds = rule.getThresholds();
        
        // Get time boundaries from thresholds
        int startHour = 6;  // Default: 6 AM
        int endHour = 23;   // Default: 11 PM
        
        if (thresholds != null) {
            if (thresholds.containsKey("startHour")) {
                startHour = parseInt(thresholds.get("startHour"));
            }
            if (thresholds.containsKey("endHour")) {
                endHour = parseInt(thresholds.get("endHour"));
            }
        }
        
        // Check transaction hour
        int transactionHour = transaction.getTimestamp().getHour();
        boolean isUnusualTime = transactionHour < startHour || transactionHour >= endHour;
        
        // Also check the flag from transaction if set
        if (transaction.getUnusualTime() != null && transaction.getUnusualTime()) {
            isUnusualTime = true;
        }
        
        if (isUnusualTime) {
            return createFraudAlert(transaction, rule, 
                    String.format("TIME_ANOMALY: Transaction at %s (outside %d:00-%d:00)", 
                            transaction.getTimestamp().toLocalTime(), startHour, endHour),
                    createEvidence("transaction_hour", "Transaction outside normal hours", transactionHour, 0.7));
        }
        return null;
    }

    private FraudAlert evaluateFrequencyRule(Transaction transaction, FraudRule rule, 
                                           Map<String, Object> history, KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert>.ReadOnlyContext ctx) throws Exception {
        // Implement frequency checking
        Map<String, Object> thresholds = rule.getThresholds();
        if (thresholds == null || !thresholds.containsKey("maxTransactionsPerHour")) {
            return null;
        }

        int maxTransactionsPerHour = parseInt(thresholds.get("maxTransactionsPerHour"));
        if (maxTransactionsPerHour == -1) {
            LOG.warn("Invalid maxTransactionsPerHour threshold for rule {}: {}", rule.getRuleId(), thresholds.get("maxTransactionsPerHour"));
            return null;
        }
        
        // Simple frequency check (in real implementation, you'd use proper time windows)
        Integer transactionCount = (Integer) history.getOrDefault("transactionCount", 0);
        transactionCount++;
        history.put("transactionCount", transactionCount);
        try { transactionHistoryState.update(history); } catch (Exception e) { }

        if (transactionCount > maxTransactionsPerHour) {
            return createFraudAlert(transaction, rule, 
                    String.format("BEHAVIORAL_ANOMALY: High frequency detected - %d transactions exceeds limit %d", 
                            transactionCount, maxTransactionsPerHour),
                    createEvidence("transaction_count", 
                            "User transaction frequency exceeded configured limit",
                            transactionCount, 0.8),
                    createEvidence("frequency_limit", 
                            String.format("Configured limit: %d transactions per hour", maxTransactionsPerHour),
                            maxTransactionsPerHour, 0.7));
        }
        
        return null;
    }

    private FraudAlert evaluateDuplicateTransactionRule(Transaction transaction, FraudRule rule, Map<String, Object> history) {
        Map<String, Object> thresholds = rule.getThresholds();
        
        // Get time window for duplicate detection (default 60 seconds)
        long timeWindowSeconds = 60;
        if (thresholds != null && thresholds.containsKey("timeWindowSeconds")) {
            timeWindowSeconds = parseLong(thresholds.get("timeWindowSeconds"));
        }
        
        String currentSignature = transaction.getAmount() + "_" + transaction.getMerchantId();
        long currentTime = System.currentTimeMillis();
        
        // Check against recent transactions
        String historyKey = "duplicates_" + rule.getRuleId();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> recentTxns = (List<Map<String, Object>>) history.get(historyKey);
        if (recentTxns == null) {
            recentTxns = new ArrayList<>();
        }
        
        // Clean old entries and check for duplicates
        long cutoffTime = currentTime - (timeWindowSeconds * 1000);
        List<Map<String, Object>> validTxns = new ArrayList<>();
        boolean isDuplicate = false;
        
        for (Map<String, Object> txn : recentTxns) {
            long txnTime = (Long) txn.get("time");
            if (txnTime >= cutoffTime) {
                validTxns.add(txn);
                if (currentSignature.equals(txn.get("signature"))) {
                    isDuplicate = true;
                }
            }
        }
        
        // Add current transaction
        Map<String, Object> currentTxn = new HashMap<>();
        currentTxn.put("signature", currentSignature);
        currentTxn.put("time", currentTime);
        validTxns.add(currentTxn);
        
        history.put(historyKey, validTxns);
        try { transactionHistoryState.update(history); } catch (Exception e) { }
        
        if (isDuplicate) {
            return createFraudAlert(transaction, rule, 
                    String.format("DUPLICATE_TRANSACTION: Same amount %s to merchant %s within %ds", 
                            transaction.getAmount(), transaction.getMerchantId(), timeWindowSeconds),
                    createEvidence("duplicate_signature", "Matching transaction found in time window", currentSignature, 0.9),
                    createEvidence("time_window", "Detection window (seconds)", timeWindowSeconds, 0.5));
        }
        
        return null;
    }

    private long parseLong(Object value) {
        if (value == null) return -1;
        try {
            if (value instanceof Number) return ((Number) value).longValue();
            if (value instanceof String) return Long.parseLong((String) value);
        } catch (NumberFormatException e) { }
        return -1;
    }

    private FraudAlert createFraudAlert(Transaction transaction, FraudRule rule, String reason, FraudAlert.Evidence... evidences) {
        FraudAlert alert = new FraudAlert();
        
        // Generate unique alert ID
        String alertId = generateAlertId(transaction, rule);
        alert.setAlertId(alertId);
        
        alert.setTransactionId(transaction.getTransactionId());
        alert.setUserId(transaction.getUserId());
        alert.setRuleId(rule.getRuleId());
        alert.setRuleName(rule.getName());
        
        // Set alert type based on rule type for better categorization
        alert.setAlertType(mapRuleTypeToAlertType(rule.getRuleType()));
        alert.setRiskScore(rule.getRiskScore());
        
        // Create reasons list with enhanced information
        List<String> reasons = new ArrayList<>();
        reasons.add(reason);
        // Add rule type context
        reasons.add(String.format("Rule Type: %s", rule.getRuleType()));
        reasons.add(String.format("Rule Priority: %d", rule.getPriority()));
        alert.setReasons(reasons);
        
        // Add evidence if provided
        if (evidences != null && evidences.length > 0) {
            List<FraudAlert.Evidence> evidenceList = new ArrayList<>();
            for (FraudAlert.Evidence evidence : evidences) {
                evidenceList.add(evidence);
            }
            alert.setEvidences(evidenceList);
        }
        
        alert.setCreatedAt(LocalDateTime.now());
        alert.setSeverity(mapRiskScoreToSeverity(rule.getRiskScore()));
        alert.setTransaction(transaction);
        
        // Set recommended action based on rule's action
        alert.setRecommendedAction(mapRuleActionToRecommendedAction(rule.getAction()));
        
        return alert;
    }

    private FraudAlert.Severity mapRiskScoreToSeverity(int riskScore) {
        if (riskScore >= 80) {
            return FraudAlert.Severity.CRITICAL;
        } else if (riskScore >= 60) {
            return FraudAlert.Severity.HIGH;
        } else if (riskScore >= 40) {
            return FraudAlert.Severity.MEDIUM;
        } else {
            return FraudAlert.Severity.LOW;
        }
    }

    /**
     * Generate unique alert ID based on transaction, rule, and timestamp
     */
    private String generateAlertId(Transaction transaction, FraudRule rule) {
        long timestamp = System.currentTimeMillis();
        // Format: ALERT-{RuleType}-{Timestamp}-{HashCode}
        String ruleTypeShort = rule.getRuleType().name().substring(0, Math.min(4, rule.getRuleType().name().length()));
        int hashCode = Math.abs((transaction.getTransactionId() + rule.getRuleId() + timestamp).hashCode());
        return String.format("ALERT-%s-%d-%d", ruleTypeShort, timestamp, hashCode % 10000);
    }

    /**
     * Create evidence for fraud alert with specific violation details
     */
    private FraudAlert.Evidence createEvidence(String type, String description, Object value, double weight) {
        FraudAlert.Evidence evidence = new FraudAlert.Evidence();
        evidence.setType(type);
        evidence.setDescription(description);
        evidence.setValue(value);
        evidence.setWeight(weight);
        return evidence;
    }

    /**
     * Map rule type to appropriate alert type for better categorization
     */
    private FraudAlert.AlertType mapRuleTypeToAlertType(FraudRule.RuleType ruleType) {
        switch (ruleType) {
            case AMOUNT_THRESHOLD:
                return FraudAlert.AlertType.AMOUNT_THRESHOLD_EXCEEDED;
            case VELOCITY_CHECK:
                return FraudAlert.AlertType.VELOCITY_EXCEEDED;
            case LOCATION_ANOMALY:
                return FraudAlert.AlertType.LOCATION_ANOMALY;
            case TIME_ANOMALY:
                return FraudAlert.AlertType.TIME_ANOMALY;
            case DUPLICATE_TRANSACTION:
                return FraudAlert.AlertType.DUPLICATE_TRANSACTION;
            default:
                return FraudAlert.AlertType.SUSPICIOUS_ACTIVITY;
        }
    }

    /**
     * Map rule action to recommended action for the fraud alert
     */
    private FraudAlert.RecommendedAction mapRuleActionToRecommendedAction(FraudRule.RuleAction ruleAction) {
        if (ruleAction == null) {
            return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW; // Default action
        }
        
        switch (ruleAction) {
            case BLOCK:
                return FraudAlert.RecommendedAction.BLOCK_TRANSACTION;
            case FLAG:
                return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW;
            case ALERT:
                return FraudAlert.RecommendedAction.CONTACT_CUSTOMER;
            case SCORE_ONLY:
                return FraudAlert.RecommendedAction.MONITOR_ACTIVITY;
            case LOG_ONLY:
                return FraudAlert.RecommendedAction.ALLOW_WITH_WARNING;
            default:
                return FraudAlert.RecommendedAction.HOLD_FOR_REVIEW;
        }
    }

    /**
     * Safely parse a double value from an Object that could be a Number or String
     */
    private double parseDouble(Object value) {
        if (value == null) {
            return -1;
        }
        
        try {
            if (value instanceof Number) {
                return ((Number) value).doubleValue();
            } else if (value instanceof String) {
                return Double.parseDouble((String) value);
            } else {
                LOG.warn("Cannot parse double from value: {} (type: {})", value, value.getClass().getSimpleName());
                return -1;
            }
        } catch (NumberFormatException e) {
            LOG.warn("Failed to parse double from value: {}, error: {}", value, e.getMessage());
            return -1;
        }
    }

    /**
     * Safely parse an int value from an Object that could be a Number or String
     */
    private int parseInt(Object value) {
        if (value == null) {
            return -1;
        }
        
        try {
            if (value instanceof Number) {
                return ((Number) value).intValue();
            } else if (value instanceof String) {
                return Integer.parseInt((String) value);
            } else {
                LOG.warn("Cannot parse int from value: {} (type: {})", value, value.getClass().getSimpleName());
                return -1;
            }
        } catch (NumberFormatException e) {
            LOG.warn("Failed to parse int from value: {}, error: {}", value, e.getMessage());
            return -1;
        }
    }
} 