/*
 * Dynamic Fraud Detection Engine
 * 
 * This Flink application implements a real-time fraud detection system that:
 * 1. Reads financial transactions from Kafka/MSK
 * 2. Reads fraud detection rules from DynamoDB Streams (for dynamic updates)
 * 3. Applies rules using broadcast state pattern
 * 4. Writes fraud alerts to DynamoDB
 * 
 * Supports both local development and AWS Managed Flink deployment.
 */

package com.example.fsi;

import com.example.fsi.model.FraudAlert;
import com.example.fsi.model.FraudRule;
import com.example.fsi.model.Transaction;
import com.example.fsi.operators.DynamicFraudDetectionProcess;
import com.example.fsi.operators.WindowedFraudDetection;
import com.example.fsi.serialization.FraudRuleDeserializationSchema;
import com.example.fsi.serialization.TransactionDeserializationSchema;
import com.example.fsi.sink.FraudAlertDynamoDbSink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.dynamodb.source.DynamoDbStreamsSource;
import org.apache.flink.connector.dynamodb.source.config.DynamodbStreamsSourceConfigConstants;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

public class DataStreamJob {

    // Configuration keys
    private static final String KAFKA_BOOTSTRAP_SERVERS = "kafka.bootstrap.servers";
    private static final String KAFKA_TOPIC_TRANSACTIONS = "kafka.topic.transactions";
    private static final String KAFKA_GROUP_ID = "kafka.group.id";
    private static final String DYNAMODB_RULES_STREAM_ARN = "dynamodb.rules.stream.arn";
    private static final String DYNAMODB_ALERTS_TABLE = "dynamodb.alerts.table";
    private static final String AWS_REGION = "aws.region";

    public static void main(String[] args) throws Exception {
        // Load configuration from Kinesis Analytics runtime
        ParameterTool params = loadConfiguration(args);
        
        System.out.println("=== Fraud Detection Engine Configuration ===");
        System.out.println("Kafka Bootstrap: " + params.get(KAFKA_BOOTSTRAP_SERVERS));
        System.out.println("Transactions Topic: " + params.get(KAFKA_TOPIC_TRANSACTIONS));
        System.out.println("Rules Stream ARN: " + params.get(DYNAMODB_RULES_STREAM_ARN));
        System.out.println("Alerts Table: " + params.get(DYNAMODB_ALERTS_TABLE));
        System.out.println("AWS Region: " + params.get(AWS_REGION));
        System.out.println("============================================");

        // Set up the execution environment for Managed Flink
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure Kafka properties for MSK IAM auth
        java.util.Properties kafkaProps = new java.util.Properties();
        kafkaProps.setProperty("security.protocol", "SASL_SSL");
        kafkaProps.setProperty("sasl.mechanism", "AWS_MSK_IAM");
        kafkaProps.setProperty("sasl.jaas.config", "software.amazon.msk.auth.iam.IAMLoginModule required;");
        kafkaProps.setProperty("sasl.client.callback.handler.class", "software.amazon.msk.auth.iam.IAMClientCallbackHandler");
        
        KafkaSource<Transaction> transactionSource = KafkaSource.<Transaction>builder()
                .setBootstrapServers(params.get(KAFKA_BOOTSTRAP_SERVERS))
                .setTopics(params.get(KAFKA_TOPIC_TRANSACTIONS))
                .setGroupId(params.get(KAFKA_GROUP_ID))
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new TransactionDeserializationSchema())
                .setProperties(kafkaProps)
                .build();

        DataStream<Transaction> transactions = env
                .fromSource(transactionSource, 
                    WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(20))
                        .withTimestampAssigner((transaction, timestamp) -> 
                            transaction.getTimestamp().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli()),
                    "Kafka Transaction Source");

        // 2. Create DynamoDB Streams source for fraud rules
        String region = params.get(AWS_REGION);
        String rulesStreamArn = params.get(DYNAMODB_RULES_STREAM_ARN);
        
        System.out.println("Using DynamoDB Stream ARN: " + rulesStreamArn);
        System.out.println("Using AWS Region: " + region);
        
        // Set AWS region as system property for SDK
        System.setProperty("aws.region", region);
        
        Configuration sourceConfig = new Configuration();
        sourceConfig.set(DynamodbStreamsSourceConfigConstants.STREAM_INITIAL_POSITION, 
            DynamodbStreamsSourceConfigConstants.InitialPosition.LATEST);
        sourceConfig.set(DynamodbStreamsSourceConfigConstants.DESCRIBE_STREAM_INCONSISTENCY_RESOLUTION_RETRY_COUNT, 10);
        sourceConfig.set(DynamodbStreamsSourceConfigConstants.SHARD_DISCOVERY_INTERVAL, Duration.ofSeconds(30));
        
        // Add AWS region to source config
        sourceConfig.setString("aws.region", region);
        
        DynamoDbStreamsSource<FraudRule> rulesSource = DynamoDbStreamsSource.<FraudRule>builder()
                .setStreamArn(rulesStreamArn)
                .setDeserializationSchema(new FraudRuleDeserializationSchema())
                .setSourceConfig(sourceConfig)
                .build();

        DataStream<FraudRule> ruleUpdates = env
                .fromSource(rulesSource, WatermarkStrategy.noWatermarks(), "DynamoDB Rules Source")
                .returns(FraudRule.class);

        // 3. Create broadcast streams for rules (one for each processor)
        BroadcastStream<FraudRule> instantRuleBroadcast = ruleUpdates.broadcast(
                DynamicFraudDetectionProcess.RULES_STATE_DESCRIPTOR);
        BroadcastStream<FraudRule> windowedRuleBroadcast = ruleUpdates.broadcast(
                WindowedFraudDetection.RULES_STATE_DESCRIPTOR);

        // 4. Instant rule detection (AMOUNT_THRESHOLD, LOCATION_ANOMALY, TIME_ANOMALY, DUPLICATE_TRANSACTION)
        DataStream<FraudAlert> instantAlerts = transactions
                .keyBy(Transaction::getUserId)
                .connect(instantRuleBroadcast)
                .process(new DynamicFraudDetectionProcess())
                .name("Instant Rule Detection");

        // 5. Windowed rule detection (VELOCITY_CHECK, BEHAVIORAL_ANOMALY)
        DataStream<FraudAlert> windowedAlerts = transactions
                .keyBy(Transaction::getUserId)
                .connect(windowedRuleBroadcast)
                .process(new WindowedFraudDetection())
                .name("Windowed Fraud Detection");

        // 6. Union both alert streams
        DataStream<FraudAlert> fraudAlerts = instantAlerts.union(windowedAlerts);
        
//        // Print fraud alerts for debugging
//        fraudAlerts.print("FRAUD ALERT");

        // 7. Write fraud alerts to DynamoDB
        String alertsTable = params.get(DYNAMODB_ALERTS_TABLE);

        fraudAlerts
                .sinkTo(FraudAlertDynamoDbSink.create(alertsTable, region))
                .name("DynamoDB Alerts Sink");

        // Execute the job
        env.execute("Dynamic Fraud Detection Engine");
    }

    /**
     * Load configuration from Kinesis Analytics runtime properties or fall back to defaults.
     */
    private static ParameterTool loadConfiguration(String[] args) {
        ParameterTool params;
        boolean isKinesisAnalytics = false;
        
        try {
            // Try to load from Kinesis Analytics runtime
            Map<String, Properties> applicationProperties = 
                com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime.getApplicationProperties();
            
            Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");
            if (flinkProperties != null) {
                params = ParameterTool.fromMap((Map) flinkProperties);
                isKinesisAnalytics = true;
                System.out.println("Loaded configuration from Kinesis Analytics runtime");
                return params;
            }
        } catch (IOException | NoClassDefFoundError e) {
            System.out.println("Kinesis Analytics runtime not available, using local defaults");
        }
        
        // Fall back to command line args if Kinesis Analytics runtime not available
        params = ParameterTool.fromArgs(args);
        
        // Apply defaults from environment variables
        Properties defaults = new Properties();
        defaults.setProperty(KAFKA_BOOTSTRAP_SERVERS, 
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", ""));
        defaults.setProperty(KAFKA_TOPIC_TRANSACTIONS, 
            System.getenv().getOrDefault("KAFKA_TOPIC_TRANSACTIONS", "financial-transactions"));
        defaults.setProperty(KAFKA_GROUP_ID, 
            System.getenv().getOrDefault("KAFKA_GROUP_ID", "fraud-detection-group"));
        
        String rulesTable = System.getenv().getOrDefault("DYNAMODB_RULES_TABLE", "FraudRules");
        String alertsTable = System.getenv().getOrDefault("DYNAMODB_ALERTS_TABLE", "FraudAlerts");
        String region = System.getenv().getOrDefault("AWS_REGION", "us-east-1");
        
        // Get stream ARN from env - REQUIRED for DynamoDB Streams
        String streamArn = System.getenv().get("DYNAMODB_RULES_STREAM_ARN");
        if (streamArn == null || streamArn.isEmpty()) {
            throw new IllegalArgumentException(
                "DYNAMODB_RULES_STREAM_ARN environment variable is required. " +
                "Get the stream ARN with: aws dynamodb describe-table --table-name " + rulesTable + 
                " --query 'Table.LatestStreamArn' --output text"
            );
        }
        
        defaults.setProperty(DYNAMODB_RULES_STREAM_ARN, streamArn);
        defaults.setProperty(DYNAMODB_ALERTS_TABLE, alertsTable);
        defaults.setProperty(AWS_REGION, region);
        
        return ParameterTool.fromMap((Map) defaults).mergeWith(params);
    }
}
