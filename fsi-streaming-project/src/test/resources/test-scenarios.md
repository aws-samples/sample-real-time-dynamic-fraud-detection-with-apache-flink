# Fraud Detection Test Scenarios Documentation

## Overview

This document describes the comprehensive test scenarios implemented for the Flink-based fraud detection system. The tests validate various fraud detection rules and realistic attack patterns.

## Supported Fraud Detection Rules

### 1. **Amount Threshold Rules** ✅ Implemented
- **Purpose**: Detect transactions exceeding configured monetary limits
- **Configuration**: `maxAmount` threshold parameter
- **Risk Factors**: Transaction amount, user spending patterns
- **Test Coverage**: 
  - High-value transactions ($15,000 > $10,000 limit)
  - Normal transactions within limits
  - Edge cases with invalid thresholds

### 2. **Velocity/Frequency Rules** ✅ Implemented  
- **Purpose**: Detect rapid transaction patterns indicating card testing or automated attacks
- **Configuration**: `maxTransactionsPerHour` parameter
- **Risk Factors**: Transaction frequency, time windows
- **Test Coverage**:
  - Card testing attacks (7 transactions vs 5 limit)
  - High-volume multi-user scenarios
  - E-commerce rapid purchases

### 3. **Location Anomaly Rules** ✅ Implemented
- **Purpose**: Identify transactions from unusual geographic locations
- **Configuration**: No specific thresholds (pattern-based)
- **Risk Factors**: Geographic distance, location history
- **Test Coverage**:
  - Interstate transactions (NY → LA)
  - International fraud (USA → Nigeria)
  - Multiple shipping addresses

### 4. **Time Pattern Anomaly Rules** ✅ Implemented
- **Purpose**: Flag transactions at unusual times for specific users
- **Configuration**: Based on `unusualTime` transaction flag
- **Risk Factors**: Time of day, user behavior patterns
- **Test Coverage**:
  - Out-of-hours transactions
  - Account takeover scenarios

### 5. **Duplicate Transaction Rules** ✅ Implemented
- **Purpose**: Detect potential duplicate or repeated transactions
- **Configuration**: Amount and merchant matching
- **Risk Factors**: Transaction similarity, timing
- **Test Coverage**:
  - Identical amount and merchant combinations
  - Rapid duplicate detection

### 6. **Behavioral Anomaly Rules** ✅ Implemented
- **Purpose**: Identify deviations from normal user behavior patterns
- **Configuration**: `maxTransactionsPerHour` and other behavioral thresholds
- **Risk Factors**: User behavior changes, transaction patterns
- **Test Coverage**:
  - Frequency violations
  - Structuring detection (money laundering)

## Fraud Scenarios Tested

### 1. **Credit Card Testing Attack**
```
Scenario: Fraudster tests stolen cards with small, rapid transactions
Rules Triggered: Velocity + Small Amount Detection
Expected Alerts: 2+ velocity violations
Risk Level: HIGH (80+ risk score)
```

### 2. **Account Takeover**
```
Scenario: Legitimate account compromised, used from different location/device
Rules Triggered: Location Anomaly + Amount Threshold + Time Anomaly
Expected Alerts: Multiple different rule types
Risk Level: CRITICAL (85+ risk score)
```

### 3. **Money Laundering (Structuring)**
```
Scenario: Multiple transactions just under reporting thresholds
Rules Triggered: Structuring Detection + Behavioral Anomaly
Expected Alerts: High-risk structuring patterns
Risk Level: CRITICAL (90+ risk score)
```

### 4. **E-commerce Fraud**
```
Scenario: Stolen card used for online purchases to multiple addresses
Rules Triggered: Velocity + Location + Duplicate Detection
Expected Alerts: Multiple fraud indicators
Risk Level: HIGH (75+ risk score)
```

### 5. **Real-time Rule Updates**
```
Scenario: Risk team adjusts thresholds dynamically during operation
Rules Triggered: Updated threshold rules
Expected Behavior: Immediate application of new parameters
```

## Test Categories

### Unit Tests (`DynamicFraudDetectionProcessTest`)
- **Individual Rule Testing**: Each rule type tested in isolation
- **Edge Cases**: Invalid configurations, null values, disabled rules
- **Alert Validation**: Complete alert content verification
- **Rule Updates**: Dynamic rule parameter changes
- **High Volume**: Multi-user performance testing

### Integration Tests (`FraudDetectionIntegrationTest`)
- **Realistic Scenarios**: End-to-end fraud detection workflows
- **Multi-Rule Interactions**: Multiple rules triggering simultaneously  
- **Attack Pattern Simulation**: Realistic fraud attack patterns
- **Dynamic Configuration**: Real-time rule adjustments

## Alert Types Generated

| Alert Type | Description | Typical Risk Score | Recommended Action |
|------------|-------------|-------------------|-------------------|
| `AMOUNT_THRESHOLD_EXCEEDED` | Transaction exceeds monetary limit | 80-95 | BLOCK_TRANSACTION |
| `VELOCITY_EXCEEDED` | Too many transactions in time window | 70-85 | HOLD_FOR_REVIEW |
| `LOCATION_ANOMALY` | Geographic anomaly detected | 65-80 | CONTACT_CUSTOMER |
| `TIME_ANOMALY` | Unusual time pattern | 60-75 | FLAG |
| `BEHAVIORAL_ANOMALY` | Deviation from normal behavior | 70-90 | ALERT |
| `DUPLICATE_TRANSACTION` | Potential duplicate detected | 85-95 | BLOCK_TRANSACTION |

## Evidence Types Collected

- **amount_violation**: Transaction amount details
- **threshold_exceeded**: Configured threshold information
- **location_change**: Geographic movement details
- **unusual_time**: Time pattern analysis
- **transaction_count**: Frequency violation details
- **duplicate_signature**: Transaction similarity metrics

## Rule Configuration Examples

### High-Value Transaction Rule
```json
{
  "ruleId": "AMOUNT_HIGH_VALUE",
  "ruleType": "AMOUNT_THRESHOLD",
  "thresholds": {
    "maxAmount": 10000.0
  },
  "riskScore": 85,
  "action": "BLOCK"
}
```

### Velocity Rule
```json
{
  "ruleId": "VELOCITY_RAPID",
  "ruleType": "BEHAVIORAL_ANOMALY", 
  "thresholds": {
    "maxTransactionsPerHour": 5
  },
  "riskScore": 80,
  "action": "ALERT"
}
```

## Performance Characteristics

- **Latency**: Sub-millisecond rule evaluation per transaction
- **Throughput**: Tested with 15+ concurrent transactions across 5 users
- **Memory**: Efficient state management using Flink's keyed state
- **Scalability**: Broadcast state pattern enables horizontal scaling

## Future Rule Types (Available but Not Yet Implemented)

1. **DEVICE_ANOMALY** - New/unusual device detection
2. **MERCHANT_BLACKLIST** - Blacklisted merchant checking
3. **SEQUENCE_ANOMALY** - Unusual transaction sequences
4. **CROSS_REFERENCE** - External data validation
5. **MACHINE_LEARNING** - ML-based anomaly detection

## Running Tests

```bash
# Run all tests
mvn test

# Run specific test class
mvn test -Dtest=DynamicFraudDetectionProcessTest

# Run integration tests only
mvn test -Dtest=FraudDetectionIntegrationTest

# Generate test report
mvn surefire-report:report
```

## Test Data Patterns

The tests use realistic transaction patterns including:
- **Normal Behavior**: Typical user spending patterns
- **Attack Patterns**: Known fraud methodologies
- **Edge Cases**: Boundary conditions and error scenarios
- **Volume Testing**: High-frequency transaction processing
- **Geographic Diversity**: Multiple countries and regions
- **Channel Diversity**: Online, mobile, ATM, branch transactions

This comprehensive test suite ensures the fraud detection system can reliably identify various fraud patterns while minimizing false positives. 