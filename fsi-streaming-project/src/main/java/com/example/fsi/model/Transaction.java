package com.example.fsi.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * Represents a financial transaction for fraud detection analysis
 */
public class Transaction implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    @JsonProperty("transactionId")
    private String transactionId;
    
    @JsonProperty("userId")
    private String userId;
    
    @JsonProperty("amount")
    private BigDecimal amount;
    
    @JsonProperty("timestamp")
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS")
    private LocalDateTime timestamp;
    
    @JsonProperty("merchantId")
    private String merchantId;
    
    @JsonProperty("merchantCategory")
    private String merchantCategory;
    
    @JsonProperty("location")
    private String location;
    
    @JsonProperty("coordinates")
    private Coordinates coordinates;
    
    @JsonProperty("cardType")
    private String cardType;
    
    @JsonProperty("channel")
    private Channel channel;
    
    @JsonProperty("ipAddress")
    private String ipAddress;
    
    @JsonProperty("deviceId")
    private String deviceId;
    
    @JsonProperty("riskScore")
    private Double riskScore;
    
    @JsonProperty("isFraud")
    private Boolean isFraud;
    
    @JsonProperty("scenario")
    private String scenario;
    
    @JsonProperty("unusual_location")
    private Boolean unusualLocation;
    
    @JsonProperty("unusual_time")
    private Boolean unusualTime;

    // Constructors
    public Transaction() {}

    public Transaction(String transactionId, String userId, BigDecimal amount) {
        this.transactionId = transactionId;
        this.userId = userId;
        this.amount = amount;
        this.timestamp = LocalDateTime.now();
    }

    // Getters and Setters
    public String getTransactionId() { return transactionId; }
    public void setTransactionId(String transactionId) { this.transactionId = transactionId; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }

    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }

    public String getMerchantId() { return merchantId; }
    public void setMerchantId(String merchantId) { this.merchantId = merchantId; }

    public String getMerchantCategory() { return merchantCategory; }
    public void setMerchantCategory(String merchantCategory) { this.merchantCategory = merchantCategory; }

    public String getLocation() { return location; }
    public void setLocation(String location) { this.location = location; }

    public Coordinates getCoordinates() { return coordinates; }
    public void setCoordinates(Coordinates coordinates) { this.coordinates = coordinates; }

    public String getCardType() { return cardType; }
    public void setCardType(String cardType) { this.cardType = cardType; }

    public Channel getChannel() { return channel; }
    public void setChannel(Channel channel) { this.channel = channel; }

    public String getIpAddress() { return ipAddress; }
    public void setIpAddress(String ipAddress) { this.ipAddress = ipAddress; }

    public String getDeviceId() { return deviceId; }
    public void setDeviceId(String deviceId) { this.deviceId = deviceId; }

    public Double getRiskScore() { return riskScore; }
    public void setRiskScore(Double riskScore) { this.riskScore = riskScore; }

    public Boolean getIsFraud() { return isFraud; }
    public void setIsFraud(Boolean isFraud) { this.isFraud = isFraud; }

    public String getScenario() { return scenario; }
    public void setScenario(String scenario) { this.scenario = scenario; }

    public Boolean getUnusualLocation() { return unusualLocation; }
    public void setUnusualLocation(Boolean unusualLocation) { this.unusualLocation = unusualLocation; }

    public Boolean getUnusualTime() { return unusualTime; }
    public void setUnusualTime(Boolean unusualTime) { this.unusualTime = unusualTime; }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Transaction that = (Transaction) o;
        return Objects.equals(transactionId, that.transactionId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(transactionId);
    }

    @Override
    public String toString() {
        return "Transaction{" +
                "transactionId='" + transactionId + '\'' +
                ", userId='" + userId + '\'' +
                ", amount=" + amount +
                ", timestamp=" + timestamp +
                ", merchantId='" + merchantId + '\'' +
                ", merchantCategory='" + merchantCategory + '\'' +
                ", location='" + location + '\'' +
                ", coordinates=" + coordinates +
                ", cardType='" + cardType + '\'' +
                ", channel=" + channel +
                ", ipAddress='" + ipAddress + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", riskScore=" + riskScore +
                ", isFraud=" + isFraud +
                ", scenario='" + scenario + '\'' +
                ", unusualLocation=" + unusualLocation +
                ", unusualTime=" + unusualTime +
                '}';
    }

    // Enums
    public enum Channel {
        ONLINE, MOBILE, ATM, POS, BRANCH, PHONE, IN_STORE, MOBILE_APP
    }

    // Inner classes
    public static class Coordinates implements Serializable {
        private static final long serialVersionUID = 1L;
        
        @JsonProperty("latitude")
        private Double latitude;
        
        @JsonProperty("longitude")
        private Double longitude;

        public Coordinates() {}

        public Coordinates(Double latitude, Double longitude) {
            this.latitude = latitude;
            this.longitude = longitude;
        }

        // Getters and Setters
        public Double getLatitude() { return latitude; }
        public void setLatitude(Double latitude) { this.latitude = latitude; }

        public Double getLongitude() { return longitude; }
        public void setLongitude(Double longitude) { this.longitude = longitude; }

        @Override
        public String toString() {
            return "Coordinates{" +
                    "latitude=" + latitude +
                    ", longitude=" + longitude +
                    '}';
        }
    }
} 