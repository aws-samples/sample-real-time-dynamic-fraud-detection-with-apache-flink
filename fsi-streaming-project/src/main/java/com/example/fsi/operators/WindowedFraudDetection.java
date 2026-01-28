package com.example.fsi.operators;

import com.example.fsi.model.FraudAlert;
import com.example.fsi.model.FraudRule;
import com.example.fsi.model.Transaction;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.*;

/**
 * Windowed fraud detection using broadcast state for dynamic rules.
 * 
 * Evaluates VELOCITY_CHECK rules by:
 * 1. Maintaining per-user transaction history with timestamps
 * 2. Using the rule's timeWindowSeconds to define the sliding window
 * 3. Counting transactions within that window
 * 4. Alerting when count exceeds maxTransactions threshold
 */
public class WindowedFraudDetection 
        extends KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(WindowedFraudDetection.class);

    // Broadcast state descriptor for windowed rules
    public static final MapStateDescriptor<String, FraudRule> RULES_STATE_DESCRIPTOR =
            new MapStateDescriptor<>(
                    "windowed-fraud-rules",
                    BasicTypeInfo.STRING_TYPE_INFO,
                    TypeInformation.of(new TypeHint<FraudRule>() {})
            );

    // Per-key state: list of transaction timestamps (for velocity counting)
    private transient ListState<TimestampedTransaction> transactionHistory;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        ListStateDescriptor<TimestampedTransaction> historyDescriptor = new ListStateDescriptor<>(
                "transaction-timestamps",
                TypeInformation.of(new TypeHint<TimestampedTransaction>() {})
        );
        transactionHistory = getRuntimeContext().getListState(historyDescriptor);
    }

    @Override
    public void processElement(Transaction transaction, ReadOnlyContext ctx, Collector<FraudAlert> out) throws Exception {
        long currentTime = ctx.timestamp() != null ? ctx.timestamp() : System.currentTimeMillis();
        String userId = transaction.getUserId();

        // Store this transaction
        TimestampedTransaction txn = new TimestampedTransaction(
                transaction.getTransactionId(),
                currentTime,
                transaction.getAmount(),
                transaction.getLocation(),
                transaction.getMerchantId()
        );
        transactionHistory.add(txn);

        // Get all velocity rules and evaluate each one
        ReadOnlyBroadcastState<String, FraudRule> rulesState = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR);
        
        for (Map.Entry<String, FraudRule> entry : rulesState.immutableEntries()) {
            FraudRule rule = entry.getValue();
            if (rule == null || !rule.isEnabled()) continue;
            
            if (rule.getRuleType() == FraudRule.RuleType.VELOCITY_CHECK) {
                FraudAlert alert = evaluateVelocityRule(transaction, rule, currentTime, userId);
                if (alert != null) {
                    out.collect(alert);
                }
            }
        }

        // Schedule cleanup timer (clean transactions older than max possible window + buffer)
        // Using 10 minutes as max reasonable window
        ctx.timerService().registerEventTimeTimer(currentTime + 10 * 60 * 1000);
    }

    @Override
    public void processBroadcastElement(FraudRule rule, Context ctx, Collector<FraudAlert> out) throws Exception {
        BroadcastState<String, FraudRule> rulesState = ctx.getBroadcastState(RULES_STATE_DESCRIPTOR);
        
        // Only store windowed rule types
        if (isWindowedRuleType(rule.getRuleType())) {
            if (!rule.isEnabled()) {
                rulesState.remove(rule.getRuleId());
                LOG.info("Removed windowed rule: {} ({})", rule.getName(), rule.getRuleId());
            } else {
                rulesState.put(rule.getRuleId(), rule);
                LOG.info("Activated windowed rule: {} - window={}s, maxTxn={}", 
                        rule.getName(), 
                        getTimeWindowSeconds(rule),
                        getMaxTransactions(rule));
            }
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<FraudAlert> out) throws Exception {
        // Clean up old transactions (older than 10 minutes)
        long cutoffTime = timestamp - 10 * 60 * 1000;
        
        List<TimestampedTransaction> toKeep = new ArrayList<>();
        for (TimestampedTransaction txn : transactionHistory.get()) {
            if (txn.timestamp >= cutoffTime) {
                toKeep.add(txn);
            }
        }
        
        transactionHistory.update(toKeep);
    }

    private boolean isWindowedRuleType(FraudRule.RuleType ruleType) {
        return ruleType == FraudRule.RuleType.VELOCITY_CHECK;
    }

    /**
     * Evaluate VELOCITY_CHECK rule:
     * Count transactions within the rule's time window and alert if exceeds threshold
     */
    private FraudAlert evaluateVelocityRule(Transaction transaction, FraudRule rule, 
                                            long currentTime, String userId) throws Exception {
        // Get rule parameters
        int maxTransactions = getMaxTransactions(rule);
        long windowSeconds = getTimeWindowSeconds(rule);
        long windowMs = windowSeconds * 1000;
        long windowStart = currentTime - windowMs;

        // Count transactions in window
        int transactionCount = 0;
        for (TimestampedTransaction txn : transactionHistory.get()) {
            if (txn.timestamp >= windowStart && txn.timestamp <= currentTime) {
                transactionCount++;
            }
        }

        LOG.debug("Velocity check for user {}: {} transactions in {}s window (threshold: {})",
                userId, transactionCount, windowSeconds, maxTransactions);

        // Check if threshold exceeded
        if (transactionCount > maxTransactions) {
            LOG.info("VELOCITY ALERT: User {} has {} transactions in {}s (max: {})",
                    userId, transactionCount, windowSeconds, maxTransactions);
            
            return createVelocityAlert(transaction, rule, transactionCount, windowSeconds, maxTransactions);
        }

        return null;
    }

    /**
     * Evaluate BEHAVIORAL_ANOMALY rule:
     * Check for unusual patterns like multiple locations in short time
     */
    private FraudAlert evaluateBehavioralRule(Transaction transaction, FraudRule rule,
                                              long currentTime, String userId) throws Exception {
        int maxLocations = getIntThreshold(rule, "maxLocations", 3);
        long windowSeconds = getTimeWindowSeconds(rule);
        long windowMs = windowSeconds * 1000;
        long windowStart = currentTime - windowMs;

        // Count unique locations in window
        Set<String> locations = new HashSet<>();
        for (TimestampedTransaction txn : transactionHistory.get()) {
            if (txn.timestamp >= windowStart && txn.timestamp <= currentTime && txn.location != null) {
                locations.add(txn.location);
            }
        }

        if (locations.size() > maxLocations) {
            LOG.info("BEHAVIORAL ALERT: User {} transacted from {} locations in {}s (max: {})",
                    userId, locations.size(), windowSeconds, maxLocations);
            
            return createBehavioralAlert(transaction, rule, locations.size(), windowSeconds, maxLocations);
        }

        return null;
    }

    private int getMaxTransactions(FraudRule rule) {
        return getIntThreshold(rule, "maxTransactions", 5);
    }

    private long getTimeWindowSeconds(FraudRule rule) {
        // Check thresholds map for timeWindowSeconds
        Map<String, Object> thresholds = rule.getThresholds();
        if (thresholds != null) {
            Object value = thresholds.get("timeWindowSeconds");
            if (value instanceof Number) return ((Number) value).longValue();
            if (value instanceof String) {
                try { return Long.parseLong((String) value); } catch (NumberFormatException e) { }
            }
        }
        
        // Fall back to timeWindow object if present
        FraudRule.TimeWindow timeWindow = rule.getTimeWindow();
        if (timeWindow != null) {
            long duration = timeWindow.getDuration();
            FraudRule.TimeWindow.TimeUnit unit = timeWindow.getUnit();
            if (unit != null) {
                switch (unit) {
                    case SECONDS: return duration;
                    case MINUTES: return duration * 60;
                    case HOURS: return duration * 3600;
                    case DAYS: return duration * 86400;
                }
            }
            return duration; // Assume seconds if no unit
        }
        
        return 60; // Default 60 seconds
    }

    private int getIntThreshold(FraudRule rule, String key, int defaultValue) {
        Map<String, Object> thresholds = rule.getThresholds();
        if (thresholds == null) return defaultValue;
        
        Object value = thresholds.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        if (value instanceof String) {
            try { return Integer.parseInt((String) value); } catch (NumberFormatException e) { }
        }
        return defaultValue;
    }


    private FraudAlert createVelocityAlert(Transaction transaction, FraudRule rule, 
                                           int transactionCount, long windowSeconds, int maxTransactions) {
        FraudAlert alert = new FraudAlert();
        alert.setAlertId("VEL-" + System.currentTimeMillis() + "-" + 
                Math.abs(transaction.getTransactionId().hashCode() % 10000));
        alert.setTransactionId(transaction.getTransactionId());
        alert.setUserId(transaction.getUserId());
        alert.setRuleId(rule.getRuleId());
        alert.setRuleName(rule.getName());
        alert.setAlertType(FraudAlert.AlertType.VELOCITY_EXCEEDED);
        alert.setSeverity(mapRiskScoreToSeverity(rule.getRiskScore()));
        alert.setRiskScore(rule.getRiskScore());
        alert.setConfidence(0.9);
        alert.setTransaction(transaction);
        alert.setCreatedAt(LocalDateTime.now());
        alert.setStatus(FraudAlert.AlertStatus.OPEN);
        alert.setRecommendedAction(FraudAlert.RecommendedAction.HOLD_FOR_REVIEW);

        List<String> reasons = new ArrayList<>();
        reasons.add(String.format("User made %d transactions in %d seconds (threshold: %d)",
                transactionCount, windowSeconds, maxTransactions));
        reasons.add(String.format("Rule: %s", rule.getName()));
        alert.setReasons(reasons);

        List<FraudAlert.Evidence> evidences = new ArrayList<>();
        evidences.add(createEvidence("transaction_count", transactionCount));
        evidences.add(createEvidence("window_seconds", windowSeconds));
        evidences.add(createEvidence("threshold", maxTransactions));
        alert.setEvidences(evidences);

        return alert;
    }

    private FraudAlert createBehavioralAlert(Transaction transaction, FraudRule rule,
                                             int locationCount, long windowSeconds, int maxLocations) {
        FraudAlert alert = new FraudAlert();
        alert.setAlertId("BEH-" + System.currentTimeMillis() + "-" + 
                Math.abs(transaction.getTransactionId().hashCode() % 10000));
        alert.setTransactionId(transaction.getTransactionId());
        alert.setUserId(transaction.getUserId());
        alert.setRuleId(rule.getRuleId());
        alert.setRuleName(rule.getName());
        alert.setAlertType(FraudAlert.AlertType.BEHAVIORAL_ANOMALY);
        alert.setSeverity(FraudAlert.Severity.CRITICAL);
        alert.setRiskScore(90);
        alert.setConfidence(0.95);
        alert.setTransaction(transaction);
        alert.setCreatedAt(LocalDateTime.now());
        alert.setStatus(FraudAlert.AlertStatus.OPEN);
        alert.setRecommendedAction(FraudAlert.RecommendedAction.BLOCK_TRANSACTION);

        List<String> reasons = new ArrayList<>();
        reasons.add(String.format("User transacted from %d locations in %d seconds (threshold: %d)",
                locationCount, windowSeconds, maxLocations));
        reasons.add("Possible card compromise - impossible travel detected");
        alert.setReasons(reasons);

        List<FraudAlert.Evidence> evidences = new ArrayList<>();
        evidences.add(createEvidence("unique_locations", locationCount));
        evidences.add(createEvidence("window_seconds", windowSeconds));
        alert.setEvidences(evidences);

        return alert;
    }

    private FraudAlert.Severity mapRiskScoreToSeverity(int riskScore) {
        if (riskScore >= 80) return FraudAlert.Severity.CRITICAL;
        if (riskScore >= 60) return FraudAlert.Severity.HIGH;
        if (riskScore >= 40) return FraudAlert.Severity.MEDIUM;
        return FraudAlert.Severity.LOW;
    }

    private FraudAlert.Evidence createEvidence(String type, Object value) {
        FraudAlert.Evidence evidence = new FraudAlert.Evidence();
        evidence.setType(type);
        evidence.setValue(value);
        evidence.setWeight(0.8);
        return evidence;
    }

    // Inner class for transaction history
    public static class TimestampedTransaction implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        public String transactionId;
        public long timestamp;
        public BigDecimal amount;
        public String location;
        public String merchantId;

        public TimestampedTransaction() {}

        public TimestampedTransaction(String transactionId, long timestamp, BigDecimal amount, 
                                      String location, String merchantId) {
            this.transactionId = transactionId;
            this.timestamp = timestamp;
            this.amount = amount;
            this.location = location;
            this.merchantId = merchantId;
        }
    }
}
