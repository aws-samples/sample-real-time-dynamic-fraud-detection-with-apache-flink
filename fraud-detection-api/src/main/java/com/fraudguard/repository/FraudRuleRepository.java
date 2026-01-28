package com.fraudguard.repository;

import com.fraudguard.model.FraudRule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.model.PageIterable;
import software.amazon.awssdk.enhanced.dynamodb.model.ScanEnhancedRequest;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

@Repository
public class FraudRuleRepository {

    private final DynamoDbTable<FraudRule> fraudRulesTable;

    @Autowired
    public FraudRuleRepository(DynamoDbTable<FraudRule> fraudRulesTable) {
        this.fraudRulesTable = fraudRulesTable;
    }

    public FraudRule save(FraudRule fraudRule) {
        if (fraudRule.getRuleId() == null) {
            fraudRule.setRuleId(generateRuleId());
        }
        fraudRule.updateTimestamp();
        fraudRulesTable.putItem(fraudRule);
        return fraudRule;
    }

    public Optional<FraudRule> findById(String ruleId) {
        Key key = Key.builder()
                .partitionValue(ruleId)
                .build();
        FraudRule rule = fraudRulesTable.getItem(key);
        return Optional.ofNullable(rule);
    }

    public List<FraudRule> findAll() {
        PageIterable<FraudRule> pages = fraudRulesTable.scan(ScanEnhancedRequest.builder().build());
        return pages.items().stream().collect(Collectors.toList());
    }

    public List<FraudRule> findByEnabled(boolean enabled) {
        return findAll().stream()
                .filter(rule -> rule.isEnabled() == enabled)
                .collect(Collectors.toList());
    }

    public List<FraudRule> findByRuleType(FraudRule.RuleType ruleType) {
        return findAll().stream()
                .filter(rule -> rule.getRuleType() == ruleType)
                .collect(Collectors.toList());
    }

    public void deleteById(String ruleId) {
        Key key = Key.builder()
                .partitionValue(ruleId)
                .build();
        fraudRulesTable.deleteItem(key);
    }

    public boolean existsById(String ruleId) {
        return findById(ruleId).isPresent();
    }

    public long countByEnabled(boolean enabled) {
        return findByEnabled(enabled).size();
    }

    public long countTotal() {
        return findAll().size();
    }

    private String generateRuleId() {
        return "rule-" + System.currentTimeMillis() + "-" + 
               (int)(Math.random() * 1000);
    }
} 