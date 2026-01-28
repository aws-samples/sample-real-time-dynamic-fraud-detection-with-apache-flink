import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';
import { NetworkConstruct } from './constructs/network-construct';
import { DynamoDbConstruct } from './constructs/dynamodb-construct';
import { MskConstruct } from './constructs/msk-construct';
import { FlinkConstruct } from './constructs/flink-construct';
import { ApiConstruct } from './constructs/api-construct';
import { GeneratorConstruct } from './constructs/generator-construct';
import { FrontendEcsConstruct } from './constructs/frontend-ecs-construct';

export interface FraudDetectionStackProps extends cdk.StackProps {
  /**
   * Environment name (dev, staging, prod)
   */
  environment?: string;
  /**
   * Allowed IP addresses for frontend access in CIDR notation
   * Example: ['203.0.113.5/32'] for a single IP
   */
  allowedIpCidrs?: string[];
}

export class FraudDetectionStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: FraudDetectionStackProps) {
    super(scope, id, props);

    const environment = props?.environment ?? 'dev';
    const isProd = environment === 'prod';

    // Add tags to all resources
    cdk.Tags.of(this).add('Project', 'FraudDetection');
    cdk.Tags.of(this).add('Environment', environment);
    cdk.Tags.of(this).add('ManagedBy', 'CDK');

    // 1. Network Infrastructure (MSK Express requires 3 AZs)
    const network = new NetworkConstruct(this, 'Network', {
      maxAzs: 3,
    });

    // 2. DynamoDB Tables
    const dynamodb = new DynamoDbConstruct(this, 'DynamoDB', {
      environment: environment,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // 3. MSK Cluster (Kafka) - Express brokers require 3 AZs
    const msk = new MskConstruct(this, 'MSK', {
      vpc: network.vpc,
      securityGroup: network.mskSecurityGroup,
      environment: environment,
      kafkaVersion: '3.6.0',
      numberOfBrokerNodes: 3,
      instanceType: isProd ? 'express.m7g.xlarge' : 'express.m7g.large',
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // MSK bootstrap brokers (IAM auth endpoint) - retrieved via Custom Resource
    const mskBootstrapBrokers = msk.bootstrapBrokers;

    // 4. Data Generator (ECS Fargate) - created before API so we can pass its endpoint
    const generator = new GeneratorConstruct(this, 'Generator', {
      vpc: network.vpc,
      securityGroup: network.flinkSecurityGroup,
      mskBootstrapBrokers: mskBootstrapBrokers,
      mskClusterArn: msk.cluster.attrArn,
      mskEncryptionKey: msk.encryptionKey,
    });

    // Ensure Generator waits for MSK cluster to be fully ready
    generator.node.addDependency(msk.cluster);

    // 5. Fraud Detection API (ECS Fargate)
    const api = new ApiConstruct(this, 'Api', {
      vpc: network.vpc,
      securityGroup: network.flinkSecurityGroup,
      fraudRulesTable: dynamodb.fraudRulesTable,
      fraudAlertsTable: dynamodb.fraudAlertsTable,
      dynamoDbEncryptionKey: dynamodb.encryptionKey,
      mskBootstrapBrokers: mskBootstrapBrokers,
      mskClusterArn: msk.cluster.attrArn,
      mskEncryptionKey: msk.encryptionKey,
      generatorEndpoint: generator.generatorEndpoint,
    });

    // Ensure API waits for DynamoDB tables and MSK to be ready
    api.node.addDependency(dynamodb.fraudRulesTable);
    api.node.addDependency(dynamodb.fraudAlertsTable);
    api.node.addDependency(msk.cluster);

    // 6. Apache Flink Application
    new FlinkConstruct(this, 'Flink', {
      vpc: network.vpc,
      securityGroup: network.flinkSecurityGroup,
      environment: environment,
      mskBootstrapBrokers: mskBootstrapBrokers,
      mskClusterArn: msk.cluster.attrArn,
      mskEncryptionKey: msk.encryptionKey,
      fraudRulesTable: dynamodb.fraudRulesTable,
      fraudAlertsTable: dynamodb.fraudAlertsTable,
      dynamoDbEncryptionKey: dynamodb.encryptionKey,
    });

    // 7. Frontend (ECS Fargate with public ALB)
    // Note: Using 'FrontendV2' to force recreation after CloudFormation drift
    const frontend = new FrontendEcsConstruct(this, 'FrontendV2', {
      vpc: network.vpc,
      securityGroup: network.frontendSecurityGroup, // Use dedicated frontend SG
      apiEndpoint: api.apiEndpoint,
      allowedIpCidrs: props?.allowedIpCidrs,
    });

    // Ensure Frontend waits for API service to be fully deployed
    frontend.node.addDependency(api.service);

    // Configure API ALB to accept traffic from Frontend ECS tasks
    api.service.loadBalancer.connections.allowFrom(
      network.frontendSecurityGroup,
      ec2.Port.tcp(80),
      'Allow HTTP from Frontend ECS tasks'
    );
    
    // Note: Generator is accessed through API proxy, no direct frontend access needed

    // CDK-nag suppressions for BucketDeployment Lambda (shared across deployments)
    NagSuppressions.addStackSuppressions(this, [
      {
        id: 'AwsSolutions-IAM4',
        reason: 'ECS task execution uses AWS managed policy - acceptable for demo',
        appliesTo: ['Policy::arn:<AWS::Partition>:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'],
      },
      {
        id: 'AwsSolutions-IAM5',
        reason: 'ECS and Lambda require wildcard permissions for various operations',
        appliesTo: ['Action::s3:*', 'Resource::*'],
      },
      {
        id: 'AwsSolutions-L1',
        reason: 'Lambda runtime is managed by CDK - using latest available',
      },
    ]);

    // Stack Outputs
    new cdk.CfnOutput(this, 'VpcId', {
      value: network.vpc.vpcId,
      description: 'VPC ID',
    });

    new cdk.CfnOutput(this, 'Environment', {
      value: environment,
      description: 'Deployment Environment',
    });

    new cdk.CfnOutput(this, 'FrontendUrl', {
      value: frontend.frontendUrl,
      description: 'Frontend Application URL',
    });

    new cdk.CfnOutput(this, 'MskBootstrapBrokers', {
      value: mskBootstrapBrokers,
      description: 'MSK Bootstrap Brokers for manual testing',
    });

    new cdk.CfnOutput(this, 'ApiUrl', {
      value: `http://${api.apiEndpoint}`,
      description: 'API Endpoint URL',
    });
  }
}
