# Fraud Detection CDK Infrastructure

This CDK project deploys the complete fraud detection system to AWS.

## Architecture

The stack deploys:

| Component | AWS Service | Description |
|-----------|-------------|-------------|
| **Frontend** | S3 + CloudFront + WAF | React dashboard (built from source, IP-restricted) |
| **API** | ECS Fargate | Spring Boot API (Docker image built from source) |
| **Data Generator** | ECS Fargate | Transaction generator (Docker image built from source) |
| **Flink** | Managed Apache Flink | Stream processing (JAR built from source via Maven) |
| **Kafka** | Amazon MSK Express | Message streaming (Express brokers, no logs) |
| **Database** | DynamoDB | Rules and alerts storage |
| **Network** | VPC | Private subnets, NAT Gateway, VPC endpoints |

## Prerequisites

- AWS CLI configured with credentials
- Node.js 18+
- Docker (for building assets)
- CDK CLI: `npm install -g aws-cdk`

## Deploy

```bash
# Install dependencies
npm install

# Bootstrap CDK (first time only)
cdk bootstrap

# Deploy the stack (open to all IPs)
cdk deploy

# Deploy with IP restriction (recommended)
cdk deploy -c allowedIps="YOUR_IP/32"

# Deploy with multiple allowed IPs
cdk deploy -c allowedIps="203.0.113.5/32,10.0.0.0/8"

# Deploy with specific environment
cdk deploy -c environment=prod -c allowedIps="YOUR_IP/32"
```

## Configuration Options

| Context Parameter | Description | Example |
|-------------------|-------------|---------|
| `environment` | Environment name (dev/staging/prod) | `-c environment=prod` |
| `allowedIps` | Comma-separated CIDR blocks for frontend access | `-c allowedIps="1.2.3.4/32"` |
| `compliance` | Compliance profile (aws-solutions/hipaa/nist/all) | `-c compliance=hipaa` |

## IP Restriction

When `allowedIps` is provided, a WAF WebACL is created that:
- Blocks all traffic by default
- Only allows requests from the specified IP addresses
- Applies to the CloudFront distribution

To find your public IP:
```bash
curl ifconfig.me
```

Then deploy with:
```bash
cdk deploy -c allowedIps="$(curl -s ifconfig.me)/32"
```

## Build Process

During `cdk deploy`, the following happens automatically:

1. **Flink JAR**: Maven builds `fsi-streaming-project` in Docker, uploads JAR to S3
2. **API Image**: Docker builds `fraud-detection-api`, pushes to ECR
3. **Generator Image**: Docker builds `fraud-data-generator`, pushes to ECR  
4. **Frontend**: npm builds React app in Docker, deploys to S3

## MSK Express Brokers

This stack uses MSK Express brokers which provide:
- Up to 3x more throughput per broker
- 20x faster scaling
- 90% faster recovery
- Pay-as-you-go storage (no EBS provisioning)
- No CloudWatch logging support (AWS limitation)

## Outputs

After deployment, you'll get:

- `FrontendUrl` - CloudFront URL for the dashboard
- `ApiUrl` - Internal ALB URL for the API
- `FlinkApplicationName` - Name of the Managed Flink application
- `AllowedIPs` - IP addresses allowed to access frontend (if configured)

## Start the Flink Application

After deployment, start the Flink application:

```bash
aws kinesisanalyticsv2 start-application \
  --application-name fraud-detection-flink \
  --run-configuration {}
```

## Cleanup

```bash
cdk destroy
```

## Cost Considerations

Main cost drivers:
- MSK Express cluster (~$0.10/GB ingested + storage)
- NAT Gateway (~$0.045/hour + data)
- Fargate tasks (~$0.04/hour per task)
- Managed Flink (~$0.11/hour per KPU)
- WAF WebACL (~$5/month + $0.60/million requests)

For development, consider destroying when not in use.
