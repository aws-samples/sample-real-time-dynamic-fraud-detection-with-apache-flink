package com.fraudguard.generator.controller;

import com.fraudguard.generator.model.Transaction;
import com.fraudguard.generator.service.TransactionGeneratorService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class GeneratorController {

    @Autowired
    private TransactionGeneratorService generatorService;

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("isGenerating", generatorService.isGenerating());
        status.put("totalTransactionsGenerated", generatorService.getTotalTransactionsGenerated());
        status.put("currentTopic", generatorService.getCurrentTopic());
        status.put("currentTps", generatorService.getCurrentTps());
        status.put("currentUsers", generatorService.getCurrentUsers());
        status.put("currentFraudProb", generatorService.getCurrentFraudProb());
        return ResponseEntity.ok(status);
    }

    @PostMapping("/start")
    public ResponseEntity<Map<String, Object>> start(@RequestBody(required = false) Map<String, Object> config) {
        String topic = config != null ? (String) config.get("topic") : null;
        int tps = config != null && config.get("tps") != null ? ((Number) config.get("tps")).intValue() : 5;
        int users = config != null && config.get("users") != null ? ((Number) config.get("users")).intValue() : 100;
        double fraudProb = config != null && config.get("fraudProb") != null ? ((Number) config.get("fraudProb")).doubleValue() : 0.05;
        
        generatorService.start(topic, tps, users, fraudProb);
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", "Generator started");
        response.put("config", Map.of("topic", topic != null ? topic : "financial-transactions", "tps", tps, "users", users, "fraudProb", fraudProb));
        return ResponseEntity.ok(response);
    }

    @PostMapping("/stop")
    public ResponseEntity<Map<String, Object>> stop() {
        generatorService.stop();
        
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("message", "Generator stopped");
        return ResponseEntity.ok(response);
    }

    @GetMapping("/schema")
    public ResponseEntity<Map<String, Object>> getSchema() {
        Map<String, Object> transactionSchema = new HashMap<>();
        transactionSchema.put("transactionId", "string");
        transactionSchema.put("userId", "string");
        transactionSchema.put("amount", "number");
        transactionSchema.put("timestamp", "datetime");
        transactionSchema.put("merchantId", "string");
        transactionSchema.put("location", "string");
        transactionSchema.put("cardType", "string");
        transactionSchema.put("channel", "string");
        transactionSchema.put("merchantCategory", "string");
        transactionSchema.put("isFraud", "boolean");
        transactionSchema.put("riskScore", "number");
        
        Map<String, Object> schema = new HashMap<>();
        schema.put("transactionSchema", transactionSchema);
        schema.put("options", generatorService.getSchema());
        return ResponseEntity.ok(schema);
    }

    @PostMapping("/send-custom")
    public ResponseEntity<Map<String, Object>> sendCustomTransaction(@RequestBody Map<String, Object> request) {
        try {
            String topic = (String) request.get("topic");
            @SuppressWarnings("unchecked")
            Map<String, Object> txnData = (Map<String, Object>) request.get("transaction");
            
            Transaction txn = new Transaction();
            txn.setTransactionId((String) txnData.get("transactionId"));
            txn.setUserId((String) txnData.get("userId"));
            txn.setAmount(((Number) txnData.get("amount")).doubleValue());
            txn.setTimestamp(java.time.LocalDateTime.now());
            txn.setMerchantId((String) txnData.getOrDefault("merchantId", "Unknown"));
            txn.setLocation((String) txnData.getOrDefault("location", "Unknown"));
            txn.setCardType((String) txnData.getOrDefault("cardType", "VISA"));
            txn.setChannel((String) txnData.getOrDefault("channel", "ONLINE"));
            txn.setMerchantCategory((String) txnData.getOrDefault("merchantCategory", "RETAIL"));
            txn.setFraud(Boolean.TRUE.equals(txnData.get("isFraud")));
            txn.setScenario((String) txnData.getOrDefault("scenario", "custom"));
            txn.setRiskScore(txnData.get("riskScore") != null ? ((Number) txnData.get("riskScore")).doubleValue() : 0.5);
            
            generatorService.sendCustomTransaction(topic, txn);
            
            return ResponseEntity.ok(Map.of("success", true, "message", "Transaction sent"));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "error", e.getMessage()));
        }
    }

    @PostMapping("/attack/velocity")
    public ResponseEntity<Map<String, Object>> triggerVelocityAttack(@RequestBody(required = false) Map<String, Object> config) {
        try {
            String userId = config != null ? (String) config.getOrDefault("userId", "ATTACKER-001") : "ATTACKER-001";
            int count = config != null && config.get("count") != null ? ((Number) config.get("count")).intValue() : 10;
            
            generatorService.triggerVelocityAttack(userId, count);
            
            return ResponseEntity.ok(Map.of(
                "success", true, 
                "message", String.format("Velocity attack triggered: %d transactions for user %s", count, userId)
            ));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "error", e.getMessage()));
        }
    }

    @PostMapping("/attack/high-amount")
    public ResponseEntity<Map<String, Object>> triggerHighAmountAttack(@RequestBody(required = false) Map<String, Object> config) {
        try {
            String userId = config != null ? (String) config.getOrDefault("userId", "ATTACKER-002") : "ATTACKER-002";
            double amount = config != null && config.get("amount") != null ? ((Number) config.get("amount")).doubleValue() : 50000.0;
            
            generatorService.triggerHighAmountAttack(userId, amount);
            
            return ResponseEntity.ok(Map.of(
                "success", true, 
                "message", String.format("High amount attack triggered: $%.2f for user %s", amount, userId)
            ));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "error", e.getMessage()));
        }
    }

    @PostMapping("/attack/location-hopping")
    public ResponseEntity<Map<String, Object>> triggerLocationHoppingAttack(@RequestBody(required = false) Map<String, Object> config) {
        try {
            String userId = config != null ? (String) config.getOrDefault("userId", "ATTACKER-003") : "ATTACKER-003";
            int locations = config != null && config.get("locations") != null ? ((Number) config.get("locations")).intValue() : 5;
            
            generatorService.triggerLocationHoppingAttack(userId, locations);
            
            return ResponseEntity.ok(Map.of(
                "success", true, 
                "message", String.format("Location hopping attack triggered: %d locations for user %s", locations, userId)
            ));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "error", e.getMessage()));
        }
    }

    @PostMapping("/attack/duplicate")
    public ResponseEntity<Map<String, Object>> triggerDuplicateAttack(@RequestBody(required = false) Map<String, Object> config) {
        try {
            String userId = config != null ? (String) config.getOrDefault("userId", "ATTACKER-004") : "ATTACKER-004";
            double amount = config != null && config.get("amount") != null ? ((Number) config.get("amount")).doubleValue() : 500.0;
            
            generatorService.triggerDuplicateAttack(userId, amount);
            
            return ResponseEntity.ok(Map.of(
                "success", true, 
                "message", String.format("Duplicate transaction attack triggered for user %s", userId)
            ));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("success", false, "error", e.getMessage()));
        }
    }
}
