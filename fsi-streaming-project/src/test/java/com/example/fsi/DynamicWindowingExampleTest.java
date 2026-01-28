package com.example.fsi;

import com.example.fsi.model.FraudRule;
import com.example.fsi.model.Transaction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

/**
 * Demonstrates dynamic windowing in fraud detection.
 * Shows how window parameters can be changed through the rules manager
 * and immediately affect the fraud detection behavior.
 */
public class DynamicWindowingExampleTest {

    @Test
    @DisplayName("Dynamic Windowing: Window Parameters from Rules Manager")
    void demonstrateDynamicWindowing() {
        
        System.out.println("\n=== DYNAMIC WINDOWING IN FRAUD DETECTION ===");
        
        System.out.println("\n🎯 PROBLEM: Static windows can't adapt to changing fraud patterns");
        System.out.println("❌ Traditional approach:");
        System.out.println("   - Hard-coded window sizes (e.g., always 1 hour)");
        System.out.println("   - Requires code changes to adjust detection sensitivity");
        System.out.println("   - Can't respond quickly to new fraud trends");
        
        System.out.println("\n✅ SOLUTION: Dynamic Windowing from Rules Manager");
        System.out.println("   - Window sizes configured through frontend");
        System.out.println("   - Real-time updates via DynamoDB streams");
        System.out.println("   - No code deployments needed");
        
        // SCENARIO 1: VELOCITY RULE WITH DYNAMIC WINDOW SIZE
        System.out.println("\n📊 SCENARIO 1: Dynamic Velocity Detection");
        demonstrateVelocityRuleDynamicWindowing();
        
        // SCENARIO 2: AMOUNT AGGREGATION WITH CONFIGURABLE WINDOWS
        System.out.println("\n💰 SCENARIO 2: Dynamic Amount Thresholds");
        demonstrateAmountRuleDynamicWindowing();
        
        // SCENARIO 3: DUPLICATE DETECTION WITH ADJUSTABLE TIME WINDOWS
        System.out.println("\n🔄 SCENARIO 3: Dynamic Duplicate Detection");
        demonstrateDuplicateRuleDynamicWindowing();
        
        // SCENARIO 4: REAL-TIME RULE UPDATES
        System.out.println("\n⚡ SCENARIO 4: Real-time Window Adjustments");
        demonstrateRealTimeWindowUpdates();
        
        System.out.println("\n🔧 IMPLEMENTATION MAPPING:");
        System.out.println();
        System.out.println("Frontend Parameter → Flink Window Implementation");
        System.out.println("=====================================");
        System.out.println("timeWindowSeconds → SlidingEventTimeWindows.of(Time.seconds(value))");
        System.out.println("timeWindowHours   → TumblingEventTimeWindows.of(Time.hours(value))");
        System.out.println("slideInterval     → SlidingEventTimeWindows.of(window, Time.seconds(slide))");
        System.out.println("maxTransactions   → Window count threshold");
        System.out.println("maxAmount         → Window amount threshold");
        
        System.out.println("\n📋 SUPPORTED DYNAMIC PARAMETERS:");
        printSupportedParameters();
        
        System.out.println("\n✅ CONCLUSION:");
        System.out.println("Dynamic windowing allows fraud analysts to adjust detection sensitivity");
        System.out.println("in real-time without any code changes or system restarts!");
    }
    
    private void demonstrateVelocityRuleDynamicWindowing() {
        System.out.println("\nVelocity Rule: Card Testing Detection");
        System.out.println("=====================================");
        
        // Show how frontend configuration maps to Flink windows
        System.out.println("Frontend Configuration:");
        System.out.println("  Rule Type: VELOCITY_CHECK");
        System.out.println("  Max Transactions: 5");
        System.out.println("  Time Window: 300 seconds (5 minutes)");
        System.out.println("  Slide Interval: 60 seconds (1 minute)");
        
        System.out.println("\nFlink Implementation:");
        System.out.println("  Window: SlidingEventTimeWindows.of(Time.seconds(300), Time.seconds(60))");
        System.out.println("  Threshold: count > 5 transactions per window");
        
        System.out.println("\nTransaction Timeline:");
        System.out.println("  13:00:00 - TXN1 ($100) ✅");
        System.out.println("  13:01:00 - TXN2 ($150) ✅");
        System.out.println("  13:02:00 - TXN3 ($200) ✅");
        System.out.println("  13:03:00 - TXN4 ($120) ✅");
        System.out.println("  13:04:00 - TXN5 ($180) ✅ (5 transactions in window)");
        System.out.println("  13:04:30 - TXN6 ($90)  ❌ FRAUD ALERT! (6 > 5 threshold)");
        
        System.out.println("\nDynamic Adjustment Example:");
        System.out.println("  Fraud Analyst: 'Too many false positives, increase threshold to 8'");
        System.out.println("  → Updates rule in frontend: maxTransactions = 8");
        System.out.println("  → DynamoDB stream triggers rule update");
        System.out.println("  → Flink immediately uses new threshold: count > 8");
        System.out.println("  → No restart required!");
    }
    
    private void demonstrateAmountRuleDynamicWindowing() {
        System.out.println("\nAmount Threshold Rule: Daily Spending Limits");
        System.out.println("============================================");
        
        System.out.println("Frontend Configuration:");
        System.out.println("  Rule Type: AMOUNT_THRESHOLD");
        System.out.println("  Max Amount: $10,000");
        System.out.println("  Time Window: 24 hours");
        System.out.println("  Window Type: Tumbling (non-overlapping)");
        
        System.out.println("\nFlink Implementation:");
        System.out.println("  Window: TumblingEventTimeWindows.of(Time.hours(24))");
        System.out.println("  Threshold: sum(amounts) > $10,000 per day");
        
        System.out.println("\nDaily Activity:");
        System.out.println("  Day 1:");
        System.out.println("    09:00 - $3,000 (Total: $3,000) ✅");
        System.out.println("    14:00 - $4,000 (Total: $7,000) ✅");
        System.out.println("    18:00 - $2,500 (Total: $9,500) ✅");
        System.out.println("    21:00 - $1,000 (Total: $10,500) ❌ FRAUD ALERT!");
        
        System.out.println("\nDynamic Adjustment Example:");
        System.out.println("  Black Friday: 'Increase limits for shopping season'");
        System.out.println("  → Frontend: maxAmount = $25,000");
        System.out.println("  → Immediate effect on all new windows");
        System.out.println("  → Higher spending allowed during promotions");
    }
    
    private void demonstrateDuplicateRuleDynamicWindowing() {
        System.out.println("\nDuplicate Detection Rule: Rapid Retry Prevention");
        System.out.println("================================================");
        
        System.out.println("Frontend Configuration:");
        System.out.println("  Rule Type: DUPLICATE_TRANSACTION");
        System.out.println("  Time Window: 180 seconds (3 minutes)");
        System.out.println("  Detection: Same amount + merchant + card");
        
        System.out.println("\nFlink Implementation:");
        System.out.println("  State: Map<signature, timestamp> with TTL = 180 seconds");
        System.out.println("  Cleanup: Timer-based expiration");
        
        System.out.println("\nDuplicate Timeline:");
        System.out.println("  15:00:00 - $250 to Starbucks ✅ First transaction");
        System.out.println("  15:00:45 - $250 to Starbucks ❌ DUPLICATE (45s later)");
        System.out.println("  15:02:30 - $250 to Starbucks ❌ DUPLICATE (2.5min later)");
        System.out.println("  15:03:30 - $250 to Starbucks ✅ OK (3.5min later, outside window)");
        
        System.out.println("\nDynamic Adjustment Example:");
        System.out.println("  Network Issues: 'Legitimate retries happening, extend window'");
        System.out.println("  → Frontend: timeWindowSeconds = 600 (10 minutes)");
        System.out.println("  → Longer detection window to catch network-related duplicates");
    }
    
    private void demonstrateRealTimeWindowUpdates() {
        System.out.println("\nReal-time Window Updates Flow");
        System.out.println("=============================");
        
        System.out.println("Step 1: Fraud Analyst observes pattern");
        System.out.println("  📊 Dashboard shows increased card testing attacks");
        System.out.println("  📈 Velocity alerts increased 300% in last hour");
        
        System.out.println("\nStep 2: Analyst adjusts rules in frontend");
        System.out.println("  🖥️  Open Rules Manager → Edit Velocity Rule");
        System.out.println("  ⚙️  Change: timeWindowSeconds: 300 → 120 (more sensitive)");
        System.out.println("  ⚙️  Change: maxTransactions: 5 → 3 (lower threshold)");
        System.out.println("  💾 Save Rule");
        
        System.out.println("\nStep 3: Real-time propagation");
        System.out.println("  📡 Frontend → API → DynamoDB");
        System.out.println("  🌊 DynamoDB Streams → Flink Operator");
        System.out.println("  ⚡ Broadcast State Update");
        System.out.println("  🔄 New windows created with updated parameters");
        
        System.out.println("\nStep 4: Immediate effect");
        System.out.println("  ⏱️  Latency: < 5 seconds end-to-end");
        System.out.println("  🎯 Next transaction batch uses new 2-minute/3-transaction limits");
        System.out.println("  📉 Card testing attacks caught faster");
        
        System.out.println("\nStep 5: Monitor and adjust");
        System.out.println("  📊 Dashboard shows effectiveness of new parameters");
        System.out.println("  🔧 Further fine-tuning if needed");
        System.out.println("  📋 No code deployments or system restarts required");
    }
    
    private void printSupportedParameters() {
        System.out.println("┌─ TIME WINDOW PARAMETERS");
        System.out.println("├─ timeWindowSeconds: Window duration in seconds");
        System.out.println("├─ timeWindowHours: Window duration in hours");
        System.out.println("├─ slideIntervalSeconds: Slide interval for sliding windows");
        System.out.println("└─ Example: 'Max 5 transactions in 300 seconds'");
        System.out.println();
        System.out.println("┌─ THRESHOLD PARAMETERS");
        System.out.println("├─ maxTransactions: Transaction count threshold per window");
        System.out.println("├─ maxAmount: Amount threshold per window");
        System.out.println("├─ maxDistanceKm: Geographic distance threshold");
        System.out.println("└─ Example: 'Max $10,000 in 24 hours'");
        System.out.println();
        System.out.println("┌─ BEHAVIOR PARAMETERS");
        System.out.println("├─ trustPeriodDays: Device trust period");
        System.out.println("├─ maxDevicesPerUser: Device count limit");
        System.out.println("├─ startHour/endHour: Time range constraints");
        System.out.println("└─ Example: 'Max 3 devices per user'");
        
        System.out.println("\n🔗 RULE TYPE MAPPING:");
        System.out.println("VELOCITY_CHECK     → timeWindowSeconds + maxTransactions");
        System.out.println("AMOUNT_THRESHOLD   → timeWindowHours + maxAmount"); 
        System.out.println("LOCATION_ANOMALY   → timeWindowHours + maxDistanceKm");
        System.out.println("DUPLICATE_TRANSACTION → timeWindowSeconds");
        System.out.println("DEVICE_ANOMALY     → trustPeriodDays + maxDevicesPerUser");
        System.out.println("TIME_ANOMALY       → startHour + endHour");
    }
} 