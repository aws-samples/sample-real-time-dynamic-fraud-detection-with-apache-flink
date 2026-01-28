# 🚨 Dynamic Fraud Detection Engine

Real-time fraud detection system built with Apache Flink, Kafka, DynamoDB, and React.

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│  React Frontend │◄──►│  Spring Boot API │◄──►│    DynamoDB     │
│  (Port 3000)    │    │   (Port 8082)    │    │  (Rules Store)  │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                │                       │
                                ▼                       ▼
                        ┌──────────────┐    ┌─────────────────────┐
                        │    Kafka     │◄──►│   Apache Flink      │
                        │ (Port 9092)  │    │ (Stream Processing) │
                        └──────────────┘    └─────────────────────┘
```

## Project Structure

```
├── cdk-infrastructure/       # AWS CDK deployment (MSK, Flink, DynamoDB, EC2)
├── fraud-detection-api/      # Spring Boot REST API
├── fraud-detection-frontend/ # React dashboard
├── fraud-data-generator/     # Test transaction generator
├── fsi-streaming-project/    # Apache Flink application
├── docker/                   # Docker configurations
├── scripts/                  # Setup and security scripts
└── docker-compose.yml        # Local development infrastructure (Kafka)
```

## Quick Start (Local Development)

### Prerequisites
- Docker & Docker Compose
- Java 11+
- Node.js 18+
- Maven 3.6+
- AWS CLI configured with credentials

### 1. Start Infrastructure

```bash
# Create DynamoDB tables and start Kafka
./scripts/setup-local.sh
```

### 2. Run Applications

**Option A: IntelliJ (Recommended)**
1. Open `fsi-streaming-project` - Run `DataStreamJob.java`
2. Open `fraud-detection-api` - Run `FraudDetectionApiApplication.java`
3. Open `fraud-data-generator` - Run `FraudDataGeneratorApplication.java`

**Option B: Command Line**
```bash
# Terminal 1: Flink Application
cd fsi-streaming-project
mvn clean package
java -jar target/fsi-streaming-project-1.0-SNAPSHOT.jar

# Terminal 2: API
cd fraud-detection-api
mvn spring-boot:run

# Terminal 3: Data Generator
cd fraud-data-generator
mvn spring-boot:run
```

### 3. Start Frontend

```bash
cd fraud-detection-frontend
npm install
npm start
```

### 4. Access Applications

| Service | URL |
|---------|-----|
| Frontend Dashboard | http://localhost:3000 |
| API | http://localhost:8082 |
| Kafka UI | http://localhost:8080 |

## Fraud Detection Rules

| Rule Type | Description |
|-----------|-------------|
| `VELOCITY_CHECK` | Multiple transactions in short time |
| `AMOUNT_THRESHOLD` | Transaction exceeds limit |
| `LOCATION_ANOMALY` | Impossible travel detection |
| `TIME_ANOMALY` | Unusual transaction time |
| `DUPLICATE_TRANSACTION` | Duplicate detection |
| `BEHAVIORAL_ANOMALY` | Deviation from normal behavior |

## AWS Deployment (CDK)

See [cdk-infrastructure/README.md](cdk-infrastructure/README.md) for production deployment.

```bash
cd cdk-infrastructure
npm install
cdk deploy -c environment=dev
```

## Security Scanning

```bash
# Run all security checks
./scripts/security-scan-all.sh

# CDK only
cd cdk-infrastructure && cdk synth 2>&1 | grep -E "^\[Error"

# Frontend only
cd fraud-detection-frontend && npm audit

# Java backends
cd fraud-detection-api && mvn dependency-check:check
cd fsi-streaming-project && mvn dependency-check:check
```

## Environment Variables

### Local Development
```bash
# API
AWS_REGION=us-east-1
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Flink
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### AWS (set in CDK)
- MSK bootstrap servers (auto-configured)
- DynamoDB tables (auto-created)
- IAM roles (auto-provisioned)

## License

Apache License 2.0
