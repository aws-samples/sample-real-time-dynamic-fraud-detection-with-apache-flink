# 🚨 Dynamic Fraud Detection Engine

Real-time fraud detection system built with Apache Flink, AWS Managed Streaming for Kafka (MSK), DynamoDB, and React.

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│  React Frontend │◄──►│  Spring Boot API │◄──►│    DynamoDB     │
│   (ECS/ALB)     │    │   (ECS/ALB)      │    │  (Rules/Alerts) │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                │                       │
                                ▼                       ▼
                        ┌──────────────┐    ┌─────────────────────┐
                        │   AWS MSK    │◄──►│  Managed Flink      │
                        │  (IAM Auth)  │    │ (Stream Processing) │
                        └──────────────┘    └─────────────────────┘
```

## Features

- ✅ Real-time fraud detection with Apache Flink
- ✅ Dynamic rule engine with DynamoDB Streams
- ✅ Kafka-based event streaming (AWS MSK)
- ✅ React dashboard with live metrics
- ✅ Automated transaction generator
- ✅ Multiple fraud detection patterns (velocity, amount, location, etc.)
- ✅ Fully automated AWS deployment with CDK

## Project Structure

```
├── cdk-infrastructure/       # AWS CDK deployment
├── fraud-detection-api/      # Spring Boot REST API
├── fraud-detection-frontend/ # React dashboard
├── fraud-data-generator/     # Transaction generator
└── fsi-streaming-project/    # Apache Flink application
```

## Prerequisites

- **AWS Account** with appropriate permissions
- **AWS CLI** configured (`aws configure`)
- **Node.js 18+** and npm
- **Docker Desktop** running
- **Maven 3.6+** and Java 11

## Deployment

### 1. Build Flink Application

```bash
cd fsi-streaming-project
mvn clean package -DskipTests
cd ..
```

### 2. Deploy to AWS

```bash
cd cdk-infrastructure
npm install

# Get your IP for frontend access
curl -s https://checkip.amazonaws.com

# Bootstrap your environment (replace YOUR_IP)
npx cdk bootstrap -c allowedIps="YOUR_IP/32" --region eu-west-1

# Deploy (replace YOUR_IP)
npx cdk deploy -c allowedIps="YOUR_IP/32" --region eu-west-1
```

**Note**: CDK automatically packages the Flink JAR and uploads it to S3.

**Deployment time**: ~30-40 minutes (because of the MSK Cluster)

### 3. Access the Dashboard

After deployment, CDK outputs the `FrontendUrl`:
```
FraudDetection-dev.FrontendUrl = http://FraudD-Front-XXXXX.eu-west-2.elb.amazonaws.com
```

Open this URL in your browser.

### 4. Start the Flink Application

The Managed Flink application is deployed in a stopped state. You need to start it manually:

```bash
# Start the Flink application
aws kinesisanalyticsv2 start-application \
  --application-name fraud-detection-flink-dev \
  --region eu-west-2

# Verify it's running
aws kinesisanalyticsv2 describe-application \
  --application-name fraud-detection-flink-dev \
  --region eu-west-2 \
  --query 'ApplicationDetail.ApplicationStatus'
```

The application status should transition from `STARTING` to `RUNNING` (this takes 2-3 minutes).

To stop the application:

```bash
aws kinesisanalyticsv2 stop-application \
  --application-name fraud-detection-flink-dev \
  --region eu-west-2 \
  --force
```

## Using the System

### Start Data Generator

1. Click "Start" in the Data Generator section
2. Transactions flow through Kafka → Flink → DynamoDB
3. Fraud alerts appear in real-time

### Simulate Attacks

Test fraud detection with attack buttons:
- **Velocity Attack** - Rapid transactions
- **High Amount** - Large transactions
- **Location Hopping** - Impossible travel
- **Duplicate Txn** - Duplicate detection

## Fraud Detection Rules

| Rule Type | Trigger Condition |
|-----------|-------------------|
| `VELOCITY_CHECK` | >3 transactions in 5 minutes |
| `AMOUNT_THRESHOLD` | Amount > $10,000 |
| `LOCATION_ANOMALY` | >500km travel in <1 hour |
| `TIME_ANOMALY` | Transactions at 2am-5am |
| `DUPLICATE_TRANSACTION` | Same amount/merchant in 10 min |
| `BEHAVIORAL_ANOMALY` | Pattern deviation |

Rules are stored in DynamoDB and update dynamically via DynamoDB Streams.

## Monitoring

### Flink Application

```bash
# View logs
aws logs tail /aws/kinesis-analytics/fraud-detection-flink-dev \
  --follow --region eu-west-2

# Check status
aws kinesisanalyticsv2 describe-application \
  --application-name fraud-detection-flink-dev \
  --region eu-west-2
```

### ECS Services

```bash
# List services
aws ecs list-services --cluster FraudDetection-dev --region eu-west-2

# Check service health
aws ecs describe-services \
  --cluster FraudDetection-dev \
  --services fraud-detection-api \
  --region eu-west-2
```

## Security Features

- ✅ VPC with private subnets
- ✅ MSK with IAM authentication
- ✅ DynamoDB encryption (KMS)
- ✅ ALB IP whitelisting
- ✅ ECS task IAM roles (least privilege)
- ✅ VPC endpoints for AWS services
- ✅ Security group isolation

## Cleanup

```bash
cd cdk-infrastructure
npx cdk destroy -c allowedIps="YOUR_IP/32" --region eu-west-2 --force
```

**Note**: If VPC deletion fails, wait 10-15 minutes for AWS to clean up network interfaces, then retry.

## Troubleshooting

### Flink Not Starting
- Check CloudWatch logs for errors
- Verify IAM permissions for DynamoDB/MSK
- Check VPC connectivity

### ECS Tasks Failing
- Verify VPC endpoints exist (ECR, S3, CloudWatch)
- Check security group rules allow outbound HTTPS
- Verify IAM task roles have required permissions

### Stack Deletion Stuck
```bash
# Skip problematic resources and continue
aws cloudformation continue-update-rollback \
  --stack-name FraudDetection-dev \
  --region eu-west-2 \
  --resources-to-skip RESOURCE_ID
```

## Cost Estimate

Monthly cost (dev environment):
- MSK Express: ~$150
- Managed Flink: ~$100
- ECS Fargate: ~$50
- DynamoDB: ~$10
- **Total**: ~$310/month

## License

Apache License 2.0
