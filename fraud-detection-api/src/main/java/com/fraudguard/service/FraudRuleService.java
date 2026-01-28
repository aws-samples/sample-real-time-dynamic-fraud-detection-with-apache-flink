package com.fraudguard.service;

import com.fraudguard.model.FraudRule;
import com.fraudguard.repository.FraudRuleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.stream.Collectors;

@Service
public class FraudRuleService {

    private static final Logger logger = LoggerFactory.getLogger(FraudRuleService.class);

    private final FraudRuleRepository fraudRuleRepository;

    @Autowired
    public FraudRuleService(FraudRuleRepository fraudRuleRepository) {
        this.fraudRuleRepository = fraudRuleRepository;
    }

    public List<FraudRule> getAllRules() {
        return fraudRuleRepository.findAll();
    }

    public Optional<FraudRule> getRuleById(String ruleId) {
        return fraudRuleRepository.findById(ruleId);
    }

    public List<FraudRule> getActiveRules() {
        return fraudRuleRepository.findByEnabled(true);
    }

    public FraudRule createRule(FraudRule fraudRule) {
        validateRule(fraudRule);
        
        if (fraudRule.getRuleId() == null) {
            fraudRule.setRuleId(generateUniqueRuleId());
        }
        
        fraudRule.setCreatedBy("system"); // In a real system, this would come from authentication
        
        FraudRule savedRule = fraudRuleRepository.save(fraudRule);
        
        // Publish rule update to Kafka for Flink consumption
        publishRuleUpdate(savedRule);
        
        logger.info("Created new fraud rule: {}", savedRule.getRuleId());
        return savedRule;
    }

    public FraudRule updateRule(String ruleId, FraudRule fraudRule) {
        Optional<FraudRule> existingRule = fraudRuleRepository.findById(ruleId);
        if (!existingRule.isPresent()) {
            throw new RuntimeException("Rule not found: " + ruleId);
        }

        validateRule(fraudRule);
        
        fraudRule.setRuleId(ruleId);
        fraudRule.setCreatedAt(existingRule.get().getCreatedAt());
        fraudRule.setCreatedBy(existingRule.get().getCreatedBy());
        
        FraudRule updatedRule = fraudRuleRepository.save(fraudRule);
        
        // Publish rule update to Kafka for Flink consumption
        publishRuleUpdate(updatedRule);
        
        logger.info("Updated fraud rule: {}", updatedRule.getRuleId());
        return updatedRule;
    }

    public FraudRule toggleRule(String ruleId) {
        Optional<FraudRule> optionalRule = fraudRuleRepository.findById(ruleId);
        if (!optionalRule.isPresent()) {
            throw new RuntimeException("Rule not found: " + ruleId);
        }

        FraudRule rule = optionalRule.get();
        rule.setEnabled(!rule.isEnabled());
        
        FraudRule updatedRule = fraudRuleRepository.save(rule);
        
        // Publish rule update to Kafka for Flink consumption
        publishRuleUpdate(updatedRule);
        
        String action = updatedRule.isEnabled() ? "enabled" : "disabled";
        logger.info("Rule {} {}: {}", action, updatedRule.getRuleId(), updatedRule.getName());
        
        return updatedRule;
    }

    public void deleteRule(String ruleId) {
        if (!fraudRuleRepository.existsById(ruleId)) {
            throw new RuntimeException("Rule not found: " + ruleId);
        }

        fraudRuleRepository.deleteById(ruleId);
        
        // Publish rule deletion to Kafka for Flink consumption
        FraudRule deletedRule = new FraudRule();
        deletedRule.setRuleId(ruleId);
        deletedRule.setEnabled(false); // Mark as disabled to signal deletion to Flink
        publishRuleUpdate(deletedRule);
        
        logger.info("Deleted fraud rule: {}", ruleId);
    }

    public Map<String, Object> getRuleMetrics() {
        List<FraudRule> allRules = getAllRules();
        long totalRules = allRules.size();
        long enabledRules = allRules.stream().filter(FraudRule::isEnabled).count();

        Map<String, Object> metrics = new HashMap<>();
        metrics.put("totalRules", totalRules);
        metrics.put("enabledRules", enabledRules);
        metrics.put("disabledRules", totalRules - enabledRules);
        metrics.put("lastUpdate", System.currentTimeMillis());

        // Group rules by type
        Map<String, Long> rulesByType = allRules.stream()
                .collect(Collectors.groupingBy(
                        rule -> rule.getRuleType().toString(),
                        Collectors.counting()));
        metrics.put("rulesByType", rulesByType);

        return metrics;
    }

    public List<Map<String, Object>> getRuleTypes() {
        // Only expose rule types that Flink actually processes
        return Arrays.asList(
                createRuleType("VELOCITY_CHECK", "Velocity Check", 
                        "Detect high frequency transactions in time window", 
                        Arrays.asList("maxTransactions", "timeWindowSeconds")),
                createRuleType("AMOUNT_THRESHOLD", "Amount Threshold", 
                        "Flag transactions exceeding amount limits", 
                        Arrays.asList("maxAmount", "currency")),
                createRuleType("LOCATION_ANOMALY", "Location Anomaly", 
                        "Detect transactions from blocked/unusual locations", 
                        Arrays.asList("blockedLocations")),
                createRuleType("TIME_ANOMALY", "Time Anomaly", 
                        "Detect transactions outside normal hours", 
                        Arrays.asList("startHour", "endHour")),
                createRuleType("DUPLICATE_TRANSACTION", "Duplicate Detection", 
                        "Identify duplicate transactions within time window", 
                        Arrays.asList("timeWindowSeconds"))
        );
    }

    private void validateRule(FraudRule rule) {
        if (rule.getName() == null || rule.getName().trim().isEmpty()) {
            throw new IllegalArgumentException("Rule name is required");
        }
        if (rule.getRuleType() == null) {
            throw new IllegalArgumentException("Rule type is required");
        }
        if (rule.getAction() == null) {
            throw new IllegalArgumentException("Rule action is required");
        }
        if (rule.getRiskScore() < 0 || rule.getRiskScore() > 100) {
            throw new IllegalArgumentException("Risk score must be between 0 and 100");
        }
        
        // Validate thresholds based on rule type
        validateThresholds(rule);
    }

    private void validateThresholds(FraudRule rule) {
        Map<String, String> thresholds = rule.getThresholds();
        if (thresholds == null || thresholds.isEmpty()) {
            throw new IllegalArgumentException("Thresholds are required");
        }

        switch (rule.getRuleType()) {
            case VELOCITY_CHECK:
                validateNumericThreshold(thresholds, "maxTransactions", 1, 1000);
                validateNumericThreshold(thresholds, "timeWindowSeconds", 1, 3600); // 1 second to 1 hour
                break;
            case AMOUNT_THRESHOLD:
                validateNumericThreshold(thresholds, "maxAmount", 0.01, 1000000);
                break;
            case LOCATION_ANOMALY:
                validateNumericThreshold(thresholds, "maxDistanceKm", 1, 50000);
                validateNumericThreshold(thresholds, "timeWindowHours", 1, 168);
                break;
            case TIME_ANOMALY:
                validateNumericThreshold(thresholds, "startHour", 0, 23);
                validateNumericThreshold(thresholds, "endHour", 0, 23);
                break;
            // Add more validations as needed
        }
    }

    private void validateNumericThreshold(Map<String, String> thresholds, String key, double min, double max) {
        String value = thresholds.get(key);
        if (value == null) {
            throw new IllegalArgumentException(key + " is required");
        }
        
        double numValue;
        try {
            numValue = Double.parseDouble(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be a number");
        }
        
        if (numValue < min || numValue > max) {
            throw new IllegalArgumentException(key + " must be between " + min + " and " + max);
        }
    }

    private void publishRuleUpdate(FraudRule rule) {
        // TODO: Implement Kafka producer to publish rule updates to fraud-rules-updates topic
        // This will be consumed by the Flink application to update its broadcast state
        logger.debug("Publishing rule update for rule: {}", rule.getRuleId());
    }

    private String generateUniqueRuleId() {
        String ruleId;
        do {
            ruleId = "rule-" + System.currentTimeMillis() + "-" + (int)(Math.random() * 1000);
        } while (fraudRuleRepository.existsById(ruleId));
        
        return ruleId;
    }

    private Map<String, Object> createRuleType(String type, String name, String description, List<String> parameters) {
        Map<String, Object> ruleType = new HashMap<>();
        ruleType.put("type", type);
        ruleType.put("name", name);
        ruleType.put("description", description);
        ruleType.put("parameters", parameters);
        return ruleType;
    }
} 