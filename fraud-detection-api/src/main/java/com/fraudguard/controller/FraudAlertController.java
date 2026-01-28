package com.fraudguard.controller;

import com.fraudguard.model.FraudAlert;
import com.fraudguard.service.FraudAlertConsumerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/fraud-alerts")
@CrossOrigin(origins = "*")
public class FraudAlertController {
    
    @Autowired
    private FraudAlertConsumerService fraudAlertConsumerService;
    
    @GetMapping
    public ResponseEntity<List<FraudAlert>> getRecentAlerts(
            @RequestParam(defaultValue = "50") int limit) {
        List<FraudAlert> alerts = fraudAlertConsumerService.getRecentAlerts(limit);
        return ResponseEntity.ok(alerts);
    }
    
    @GetMapping("/metrics")
    public ResponseEntity<Map<String, Object>> getAlertMetrics() {
        Map<String, Object> metrics = fraudAlertConsumerService.getAlertMetrics();
        return ResponseEntity.ok(metrics);
    }
    
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> getHealth() {
        Map<String, Object> health = Map.of(
            "status", "UP",
            "consumer", "running",
            "totalAlertsProcessed", fraudAlertConsumerService.getTotalAlertsProcessed()
        );
        return ResponseEntity.ok(health);
    }
} 