package com.fraudguard.generator.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fraudguard.generator.model.Transaction;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class TransactionGeneratorService {

    @Value("${kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Value("${spring.profiles.active:local}")
    private String activeProfile;

    private KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> generatorTask;
    
    private final AtomicBoolean isGenerating = new AtomicBoolean(false);
    private final AtomicLong totalTransactionsGenerated = new AtomicLong(0);
    
    private String currentTopic = "financial-transactions";
    private int currentTps = 5;
    private int currentUsers = 100;
    private double currentFraudProb = 0.05;

    // Reference data
    private static final String[] MERCHANTS = {"Amazon", "Walmart", "Target", "BestBuy", "Costco", "HomeDepot", "Starbucks", "McDonalds", "Shell", "Chevron"};
    private static final String[] LOCATIONS = {"New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia", "San Antonio", "San Diego", "Dallas", "San Jose"};
    private static final String[] CARD_TYPES = {"VISA", "MASTERCARD", "AMEX", "DISCOVER"};
    private static final String[] CHANNELS = {"ONLINE", "POS", "ATM", "MOBILE_APP"};
    private static final String[] CATEGORIES = {"RETAIL", "GROCERY", "RESTAURANT", "GAS", "TRAVEL", "ENTERTAINMENT", "UTILITIES"};

    private final Random random = new Random();

    public TransactionGeneratorService() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    @PostConstruct
    public void init() {
        this.scheduler = Executors.newScheduledThreadPool(2);
        // Lazy init Kafka producer - don't fail startup if MSK not ready
        System.out.println("TransactionGeneratorService initialized. Kafka will connect on first use: " + bootstrapServers);
        
        // Initialize Kafka topics on startup
        initializeTopics();
    }
    
    private void initializeTopics() {
        if (!"aws".equals(activeProfile)) {
            System.out.println("Skipping topic initialization for local profile");
            return;
        }
        
        System.out.println("Initializing Kafka topics...");
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "AWS_MSK_IAM");
        props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required awsDebugCreds=true;");
        props.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        props.put("request.timeout.ms", "30000");
        props.put("default.api.timeout.ms", "60000");
        
        try (org.apache.kafka.clients.admin.AdminClient adminClient = org.apache.kafka.clients.admin.AdminClient.create(props)) {
            java.util.List<org.apache.kafka.clients.admin.NewTopic> topics = java.util.Arrays.asList(
                new org.apache.kafka.clients.admin.NewTopic("financial-transactions", 4, (short) 2)
                    .configs(java.util.Map.of("retention.ms", "86400000")),
                new org.apache.kafka.clients.admin.NewTopic("fraud-alerts", 4, (short) 2)
                    .configs(java.util.Map.of("retention.ms", "604800000"))
            );
            
            adminClient.createTopics(topics).all().get(60, java.util.concurrent.TimeUnit.SECONDS);
            System.out.println("✅ Kafka topics created successfully");
            
            var topicNames = adminClient.listTopics().names().get(30, java.util.concurrent.TimeUnit.SECONDS);
            System.out.println("Available topics: " + topicNames);
        } catch (org.apache.kafka.common.errors.TopicExistsException e) {
            System.out.println("Topics already exist - continuing");
        } catch (Exception e) {
            System.err.println("⚠️  Failed to create topics: " + e.getMessage());
            System.err.println("Topics may be auto-created on first use");
        }
    }
    
    private synchronized void ensureProducer() {
        if (this.producer == null) {
            try {
                Properties props = new Properties();
                props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
                props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
                props.put(ProducerConfig.ACKS_CONFIG, "1");
                
                // Use AWS MSK IAM Authentication only for AWS profile
                if ("aws".equals(activeProfile)) {
                    System.out.println("Using AWS MSK IAM authentication");
                    props.put("security.protocol", "SASL_SSL");
                    props.put("sasl.mechanism", "AWS_MSK_IAM");
                    props.put("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required awsDebugCreds=true;");
                    props.put("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
                    System.out.println("Bootstrap Servers: " + bootstrapServers);
                } else {
                    System.out.println("Using PLAINTEXT authentication for local development");
                    props.put("security.protocol", "PLAINTEXT");
                }
                
                this.producer = new KafkaProducer<>(props);
                System.out.println("✅ Kafka producer connected successfully to: " + bootstrapServers);
            } catch (Exception e) {
                System.err.println("❌ Failed to create Kafka producer: " + e.getClass().getName() + ": " + e.getMessage());
                e.printStackTrace();
                throw new RuntimeException("Failed to construct kafka producer", e);
            }
        }
    }

    @PreDestroy
    public void cleanup() {
        stop();
        if (producer != null) producer.close();
        if (scheduler != null) scheduler.shutdown();
    }

    public synchronized void start(String topic, int tps, int users, double fraudProb) {
        if (isGenerating.get()) {
            stop();
        }
        
        this.currentTopic = topic != null ? topic : "financial-transactions";
        this.currentTps = tps > 0 ? tps : 5;
        this.currentUsers = users > 0 ? users : 100;
        this.currentFraudProb = fraudProb >= 0 ? fraudProb : 0.05;
        
        // Ensure TPS is at least 1 to avoid division by zero or invalid interval
        if (this.currentTps < 1) {
            this.currentTps = 1;
        }
        
        long intervalMs = Math.max(1, 1000 / currentTps); // Minimum 1ms interval
        
        generatorTask = scheduler.scheduleAtFixedRate(this::generateAndSend, 0, intervalMs, TimeUnit.MILLISECONDS);
        isGenerating.set(true);
        
        System.out.println("Started generating transactions: topic=" + currentTopic + ", tps=" + currentTps + ", interval=" + intervalMs + "ms");
    }

    public synchronized void stop() {
        if (generatorTask != null) {
            generatorTask.cancel(false);
            generatorTask = null;
        }
        isGenerating.set(false);
        System.out.println("Stopped generating transactions");
    }

    private void generateAndSend() {
        try {
            ensureProducer();
            Transaction txn = generateTransaction();
            String json = objectMapper.writeValueAsString(txn);
            
            ProducerRecord<String, String> record = new ProducerRecord<>(currentTopic, txn.getTransactionId(), json);
            producer.send(record);
            
            totalTransactionsGenerated.incrementAndGet();
        } catch (Exception e) {
            System.err.println("Error generating transaction: " + e.getMessage());
        }
    }

    private Transaction generateTransaction() {
        Transaction txn = new Transaction();
        
        boolean isFraud = random.nextDouble() < currentFraudProb;
        String userId = "USER-" + String.format("%04d", random.nextInt(currentUsers));
        
        txn.setTransactionId("TXN-" + System.currentTimeMillis() + "-" + String.format("%06d", random.nextInt(1000000)));
        txn.setUserId(userId);
        txn.setTimestamp(LocalDateTime.now());
        txn.setMerchantId(MERCHANTS[random.nextInt(MERCHANTS.length)]);
        txn.setLocation(LOCATIONS[random.nextInt(LOCATIONS.length)]);
        txn.setCardType(CARD_TYPES[random.nextInt(CARD_TYPES.length)]);
        txn.setChannel(CHANNELS[random.nextInt(CHANNELS.length)]);
        txn.setMerchantCategory(CATEGORIES[random.nextInt(CATEGORIES.length)]);
        
        if (isFraud) {
            // Generate suspicious transaction
            int fraudType = random.nextInt(4);
            switch (fraudType) {
                case 0: // High amount
                    txn.setAmount(5000 + random.nextDouble() * 10000);
                    txn.setScenario("high-amount");
                    break;
                case 1: // Unusual time (late night)
                    txn.setAmount(100 + random.nextDouble() * 500);
                    txn.setUnusual_time(true);
                    txn.setScenario("unusual-time");
                    break;
                case 2: // Unusual location
                    txn.setAmount(200 + random.nextDouble() * 800);
                    txn.setUnusual_location(true);
                    txn.setScenario("unusual-location");
                    break;
                default: // Velocity (will be detected by pattern)
                    txn.setAmount(50 + random.nextDouble() * 200);
                    txn.setScenario("velocity-attack");
            }
            txn.setFraud(true);
            txn.setRiskScore(0.7 + random.nextDouble() * 0.3);
        } else {
            // Normal transaction
            txn.setAmount(10 + random.nextDouble() * 200);
            txn.setFraud(false);
            txn.setScenario("normal");
            txn.setRiskScore(random.nextDouble() * 0.3);
        }
        
        txn.setCoordinates(Map.of(
            "latitude", 25.0 + random.nextDouble() * 25,
            "longitude", -125.0 + random.nextDouble() * 50
        ));
        
        return txn;
    }

    public void sendCustomTransaction(String topic, Transaction transaction) throws Exception {
        ensureProducer();
        String json = objectMapper.writeValueAsString(transaction);
        ProducerRecord<String, String> record = new ProducerRecord<>(
            topic != null ? topic : currentTopic, 
            transaction.getTransactionId(), 
            json
        );
        producer.send(record).get();
        totalTransactionsGenerated.incrementAndGet();
    }

    // Status getters
    public boolean isGenerating() { return isGenerating.get(); }
    public long getTotalTransactionsGenerated() { return totalTransactionsGenerated.get(); }
    public String getCurrentTopic() { return currentTopic; }
    public int getCurrentTps() { return currentTps; }
    public int getCurrentUsers() { return currentUsers; }
    public double getCurrentFraudProb() { return currentFraudProb; }
    
    public Map<String, Object> getSchema() {
        Map<String, Object> schema = new HashMap<>();
        schema.put("merchants", Arrays.asList(MERCHANTS));
        schema.put("locations", Arrays.asList(LOCATIONS));
        schema.put("cardTypes", Arrays.asList(CARD_TYPES));
        schema.put("channels", Arrays.asList(CHANNELS));
        schema.put("categories", Arrays.asList(CATEGORIES));
        return schema;
    }

    // Attack simulation methods
    public void triggerVelocityAttack(String userId, int count) throws Exception {
        System.out.println("Triggering velocity attack: " + count + " transactions for " + userId);
        for (int i = 0; i < count; i++) {
            Transaction txn = new Transaction();
            txn.setTransactionId("TXN-VEL-" + System.currentTimeMillis() + "-" + i);
            txn.setUserId(userId);
            txn.setAmount(50 + random.nextDouble() * 150);
            txn.setTimestamp(LocalDateTime.now());
            txn.setMerchantId(MERCHANTS[random.nextInt(MERCHANTS.length)]);
            txn.setLocation(LOCATIONS[random.nextInt(LOCATIONS.length)]);
            txn.setCardType("VISA");
            txn.setChannel("ONLINE");
            txn.setMerchantCategory("RETAIL");
            txn.setFraud(true);
            txn.setScenario("velocity-attack");
            txn.setRiskScore(0.8);
            
            sendCustomTransaction(currentTopic, txn);
            Thread.sleep(100); // Small delay between transactions
        }
    }

    public void triggerHighAmountAttack(String userId, double amount) throws Exception {
        System.out.println("Triggering high amount attack: $" + amount + " for " + userId);
        Transaction txn = new Transaction();
        txn.setTransactionId("TXN-HIGH-" + System.currentTimeMillis());
        txn.setUserId(userId);
        txn.setAmount(amount);
        txn.setTimestamp(LocalDateTime.now());
        txn.setMerchantId("LuxuryStore");
        txn.setLocation("Las Vegas");
        txn.setCardType("AMEX");
        txn.setChannel("POS");
        txn.setMerchantCategory("RETAIL");
        txn.setFraud(true);
        txn.setScenario("high-amount");
        txn.setRiskScore(0.95);
        
        sendCustomTransaction(currentTopic, txn);
    }

    public void triggerLocationHoppingAttack(String userId, int locationCount) throws Exception {
        System.out.println("Triggering location hopping attack: " + locationCount + " locations for " + userId);
        String[] attackLocations = {"New York", "London", "Tokyo", "Sydney", "Dubai", "Paris", "Moscow", "Beijing"};
        
        for (int i = 0; i < Math.min(locationCount, attackLocations.length); i++) {
            Transaction txn = new Transaction();
            txn.setTransactionId("TXN-LOC-" + System.currentTimeMillis() + "-" + i);
            txn.setUserId(userId);
            txn.setAmount(100 + random.nextDouble() * 300);
            txn.setTimestamp(LocalDateTime.now());
            txn.setMerchantId(MERCHANTS[random.nextInt(MERCHANTS.length)]);
            txn.setLocation(attackLocations[i]);
            txn.setCardType("MASTERCARD");
            txn.setChannel("POS");
            txn.setMerchantCategory("RETAIL");
            txn.setFraud(true);
            txn.setUnusual_location(true);
            txn.setScenario("location-hopping");
            txn.setRiskScore(0.9);
            
            sendCustomTransaction(currentTopic, txn);
            Thread.sleep(200);
        }
    }

    public void triggerDuplicateAttack(String userId, double amount) throws Exception {
        System.out.println("Triggering duplicate attack for " + userId);
        String merchantId = "DuplicateMerchant";
        
        for (int i = 0; i < 3; i++) {
            Transaction txn = new Transaction();
            txn.setTransactionId("TXN-DUP-" + System.currentTimeMillis() + "-" + i);
            txn.setUserId(userId);
            txn.setAmount(amount);
            txn.setTimestamp(LocalDateTime.now());
            txn.setMerchantId(merchantId);
            txn.setLocation("Chicago");
            txn.setCardType("VISA");
            txn.setChannel("ONLINE");
            txn.setMerchantCategory("RETAIL");
            txn.setFraud(true);
            txn.setScenario("duplicate");
            txn.setRiskScore(0.85);
            
            sendCustomTransaction(currentTopic, txn);
            Thread.sleep(500);
        }
    }
}
