package com.example.fsi;

import com.example.fsi.model.Transaction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Demonstrates how windowing works for fraud detection rules.
 * This clarifies the concepts behind time-based fraud detection.
 */
public class WindowingExampleTest {

    @Test
    @DisplayName("Windowing Concepts for Fraud Detection")
    void demonstrateWindowingConcepts() {
        
        System.out.println("\n=== WINDOWING IN FRAUD DETECTION ===");
        
        System.out.println("\n🕐 PROBLEM: Time-based fraud detection needs proper windows");
        System.out.println("❌ Current implementation issues:");
        System.out.println("   - No time boundaries for 'transactions per hour'");
        System.out.println("   - Behavioral anomaly counts ALL transactions ever");
        System.out.println("   - Duplicate detection only compares with last transaction");
        System.out.println("   - No way to expire old data");
        
        System.out.println("\n✅ SOLUTION: Flink Windowing");
        
        // 1. VELOCITY DETECTION WITH SLIDING WINDOWS
        System.out.println("\n📊 1. VELOCITY DETECTION - Sliding Windows");
        System.out.println("Rule: Max 5 transactions per hour");
        System.out.println("Window: 1 hour sliding every 10 minutes");
        System.out.println();
        
        demonstrateVelocityWindowing();
        
        // 2. AMOUNT AGGREGATION WITH TUMBLING WINDOWS  
        System.out.println("\n💰 2. AMOUNT AGGREGATION - Tumbling Windows");
        System.out.println("Rule: Max $10,000 per day per user");
        System.out.println("Window: 24-hour tumbling windows (non-overlapping)");
        System.out.println();
        
        demonstrateAmountWindowing();
        
        // 3. DUPLICATE DETECTION WITH PROCESS FUNCTION + TIMERS
        System.out.println("\n🔄 3. DUPLICATE DETECTION - Process Function with Timers");
        System.out.println("Rule: No duplicate transactions within 5 minutes");
        System.out.println("Implementation: State + cleanup timers");
        System.out.println();
        
        demonstrateDuplicateDetection();
        
        // 4. WINDOW TYPES COMPARISON
        System.out.println("\n🏗️ WINDOW TYPES FOR FRAUD DETECTION:");
        System.out.println();
        System.out.println("┌─ TUMBLING WINDOWS (Non-overlapping)");
        System.out.println("├─ Use case: Daily/hourly spending limits");
        System.out.println("├─ Example: Max $10k per day");
        System.out.println("└─ [00:00-24:00] [24:00-48:00] [48:00-72:00]");
        System.out.println();
        System.out.println("┌─ SLIDING WINDOWS (Overlapping)");
        System.out.println("├─ Use case: Velocity checks, moving averages");
        System.out.println("├─ Example: Max 5 txns per hour, check every 10 min");
        System.out.println("└─ [00:00-01:00] [00:10-01:10] [00:20-01:20]");
        System.out.println();
        System.out.println("┌─ SESSION WINDOWS");
        System.out.println("├─ Use case: User activity sessions");
        System.out.println("├─ Example: Group transactions in active sessions");
        System.out.println("└─ [Activity gap-based boundaries]");
        System.out.println();
        System.out.println("┌─ PROCESS FUNCTION + TIMERS");
        System.out.println("├─ Use case: Complex time-based logic");
        System.out.println("├─ Example: Duplicate detection, pattern matching");
        System.out.println("└─ [Custom state management with cleanup]");
        
        System.out.println("\n⚡ EVENT TIME vs PROCESSING TIME:");
        System.out.println("✅ Event Time: When transaction actually occurred");
        System.out.println("   - Use for fraud detection (handles late arrivals)");
        System.out.println("   - Requires watermarks for out-of-order events");
        System.out.println();
        System.out.println("❌ Processing Time: When Flink processes the event");
        System.out.println("   - Not reliable for fraud detection");
        System.out.println("   - Can miss fraud due to processing delays");
        
        System.out.println("\n🔧 IMPLEMENTATION PATTERNS:");
        System.out.println();
        System.out.println("Pattern 1: Window + Aggregate + Process");
        System.out.println("  stream.window(TumblingEventTimeWindows.of(Time.hours(1)))");
        System.out.println("        .aggregate(new TransactionCounter(), new FraudDetector())");
        System.out.println();
        System.out.println("Pattern 2: KeyedProcessFunction + State + Timers");
        System.out.println("  stream.keyBy(Transaction::getUserId)");
        System.out.println("        .process(new DuplicateDetector(Duration.ofMinutes(5)))");
        System.out.println();
        System.out.println("Pattern 3: CEP (Complex Event Processing) for Patterns");
        System.out.println("  Pattern.begin(\"start\").where(condition1)");
        System.out.println("         .next(\"next\").where(condition2)");
        System.out.println("         .within(Time.minutes(5))");
        
        System.out.println("\n✅ CONCLUSION:");
        System.out.println("Proper windowing is ESSENTIAL for time-based fraud detection!");
        System.out.println("Choose the right window type based on your fraud rule requirements.");
    }
    
    private void demonstrateVelocityWindowing() {
        System.out.println("Transaction Timeline (User: Alice):");
        
        LocalDateTime baseTime = LocalDateTime.of(2024, 1, 1, 10, 0);
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm");
        
        Transaction[] transactions = {
            createTransaction("TXN1", "Alice", 100.0, baseTime.plusMinutes(5)),
            createTransaction("TXN2", "Alice", 200.0, baseTime.plusMinutes(15)),
            createTransaction("TXN3", "Alice", 150.0, baseTime.plusMinutes(25)),
            createTransaction("TXN4", "Alice", 300.0, baseTime.plusMinutes(35)),
            createTransaction("TXN5", "Alice", 250.0, baseTime.plusMinutes(45)),
            createTransaction("TXN6", "Alice", 400.0, baseTime.plusMinutes(55))  // 6th transaction
        };
        
        for (Transaction txn : transactions) {
            System.out.println(String.format("  %s: %s - $%s", 
                txn.getTimestamp().format(formatter), 
                txn.getTransactionId(), 
                txn.getAmount()));
        }
        
        System.out.println("\nSliding Window Analysis (1 hour windows, every 10 minutes):");
        System.out.println("  Window [10:00-11:00]: 6 transactions ❌ FRAUD (>5)");
        System.out.println("  Window [10:10-11:10]: 5 transactions ✅ OK");
        System.out.println("  Window [10:20-11:20]: 4 transactions ✅ OK");
        System.out.println("  → First window catches the velocity fraud!");
    }
    
    private void demonstrateAmountWindowing() {
        System.out.println("Daily Spending (User: Bob):");
        
        LocalDateTime day1 = LocalDateTime.of(2024, 1, 1, 9, 0);
        LocalDateTime day2 = LocalDateTime.of(2024, 1, 2, 9, 0);
        
        System.out.println("  Day 1 (Jan 1):");
        System.out.println("    09:00: $3,000");
        System.out.println("    14:00: $4,500");
        System.out.println("    18:00: $3,500");
        System.out.println("    Total: $11,000 ❌ FRAUD (>$10,000)");
        System.out.println();
        System.out.println("  Day 2 (Jan 2):");
        System.out.println("    09:00: $2,000");
        System.out.println("    15:00: $3,000");
        System.out.println("    Total: $5,000 ✅ OK");
        System.out.println();
        System.out.println("Tumbling Window Analysis:");
        System.out.println("  Window [Jan 1 00:00 - Jan 2 00:00]: $11,000 ❌ FRAUD");
        System.out.println("  Window [Jan 2 00:00 - Jan 3 00:00]: $5,000 ✅ OK");
    }
    
    private void demonstrateDuplicateDetection() {
        System.out.println("Duplicate Detection Timeline (User: Carol):");
        
        LocalDateTime baseTime = LocalDateTime.of(2024, 1, 1, 14, 0);
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm:ss");
        
        System.out.println("  14:00:00: $500 to Amazon ✅ First transaction");
        System.out.println("  14:00:30: $500 to Amazon ❌ DUPLICATE (30s later)");
        System.out.println("  14:03:00: $500 to Amazon ❌ DUPLICATE (3min later)");
        System.out.println("  14:06:00: $500 to Amazon ✅ OK (6min later, outside 5min window)");
        System.out.println();
        System.out.println("Process Function Logic:");
        System.out.println("  1. Store transaction signature in state");
        System.out.println("  2. Set cleanup timer for signature (now + 5 minutes)");
        System.out.println("  3. On new transaction, check against stored signatures");
        System.out.println("  4. On timer, remove old signatures from state");
        System.out.println("  5. Generate alert if duplicate found within window");
    }
    
    private Transaction createTransaction(String id, String userId, double amount, LocalDateTime timestamp) {
        Transaction txn = new Transaction(id, userId, BigDecimal.valueOf(amount));
        txn.setTimestamp(timestamp);
        txn.setMerchantId("MERCHANT_001");
        return txn;
    }
} 