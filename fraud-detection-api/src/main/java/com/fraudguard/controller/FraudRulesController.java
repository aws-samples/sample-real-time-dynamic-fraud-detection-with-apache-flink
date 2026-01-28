package com.fraudguard.controller;

import com.fraudguard.model.FraudRule;
import com.fraudguard.service.FraudRuleService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.ResponseEntity;
import java.util.*;

@RestController
@RequestMapping("/api/rules")
@CrossOrigin(origins = "*")
public class FraudRulesController {

    private final FraudRuleService fraudRuleService;

    @Autowired
    public FraudRulesController(FraudRuleService fraudRuleService) {
        this.fraudRuleService = fraudRuleService;
    }

    @GetMapping
    public ResponseEntity<List<FraudRule>> getAllRules() {
        List<FraudRule> rules = fraudRuleService.getAllRules();
        return ResponseEntity.ok(rules);
    }

    @GetMapping("/{ruleId}")
    public ResponseEntity<FraudRule> getRule(@PathVariable String ruleId) {
        Optional<FraudRule> rule = fraudRuleService.getRuleById(ruleId);
        if (!rule.isPresent()) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(rule.get());
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> createRule(@RequestBody FraudRule fraudRule) {
        try {
            FraudRule createdRule = fraudRuleService.createRule(fraudRule);
            return ResponseEntity.ok(Map.of(
                "status", "created",
                "message", "Rule created successfully",
                "rule", createdRule
            ));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of(
                "status", "error",
                "message", e.getMessage()
            ));
        }
    }

    @PutMapping("/{ruleId}")
    public ResponseEntity<Map<String, Object>> updateRule(
            @PathVariable String ruleId, 
            @RequestBody FraudRule fraudRule) {
        try {
            FraudRule updatedRule = fraudRuleService.updateRule(ruleId, fraudRule);
            return ResponseEntity.ok(Map.of(
                "status", "updated",
                "message", "Rule updated successfully",
                "rule", updatedRule
            ));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of(
                "status", "error",
                "message", e.getMessage()
            ));
        } catch (RuntimeException e) {
            return ResponseEntity.notFound().build();
        }
    }

    @PatchMapping("/{ruleId}/toggle")
    public ResponseEntity<Map<String, Object>> toggleRule(@PathVariable String ruleId) {
        try {
            FraudRule updatedRule = fraudRuleService.toggleRule(ruleId);
            String action = updatedRule.isEnabled() ? "enabled" : "disabled";
            
            return ResponseEntity.ok(Map.of(
                "status", action,
                "message", String.format("Rule %s successfully", action),
                "rule", updatedRule
            ));
        } catch (RuntimeException e) {
            return ResponseEntity.notFound().build();
        }
    }

    @DeleteMapping("/{ruleId}")
    public ResponseEntity<Map<String, String>> deleteRule(@PathVariable String ruleId) {
        try {
            fraudRuleService.deleteRule(ruleId);
            return ResponseEntity.ok(Map.of(
                "status", "deleted",
                "message", "Rule deleted successfully"
            ));
        } catch (RuntimeException e) {
            return ResponseEntity.notFound().build();
        }
    }

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> metrics = fraudRuleService.getRuleMetrics();
        Map<String, Object> status = new HashMap<>();
        status.put("active", true);
        status.put("totalRules", metrics.get("totalRules"));
        status.put("enabledRules", metrics.get("enabledRules"));
        status.put("disabledRules", metrics.get("disabledRules"));
        status.put("lastUpdate", metrics.get("lastUpdate"));
        
        return ResponseEntity.ok(status);
    }

    @GetMapping("/types")
    public ResponseEntity<List<Map<String, Object>>> getRuleTypes() {
        List<Map<String, Object>> ruleTypes = fraudRuleService.getRuleTypes();
        return ResponseEntity.ok(ruleTypes);
    }

    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> getRuleMetrics() {
        Map<String, Object> metrics = fraudRuleService.getRuleMetrics();
        
        // Add simulated performance data (in production, this would come from monitoring)
        List<Map<String, Object>> rulePerformance = new ArrayList<>();
        List<FraudRule> allRules = fraudRuleService.getAllRules();
        
        for (FraudRule rule : allRules) {
            Map<String, Object> performance = new HashMap<>();
            performance.put("ruleId", rule.getRuleId());
            performance.put("ruleName", rule.getName());
            performance.put("triggered", (int) (Math.random() * 1000));
            performance.put("falsePositives", (int) (Math.random() * 50));
            performance.put("accuracy", 85 + (Math.random() * 15)); // 85-100%
            performance.put("enabled", rule.isEnabled());
            rulePerformance.add(performance);
        }
        
        metrics.put("rulePerformance", rulePerformance);
        metrics.put("totalAlerts", 1247);
        metrics.put("avgAccuracy", 92.3);
        metrics.put("topPerformingRule", "velocity_check");
        
        return ResponseEntity.ok(metrics);
    }

} 