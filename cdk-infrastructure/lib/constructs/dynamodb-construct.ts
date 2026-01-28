import * as cdk from 'aws-cdk-lib';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as kms from 'aws-cdk-lib/aws-kms';
import { Construct } from 'constructs';

export interface DynamoDbConstructProps {
  environment: string;
  removalPolicy?: cdk.RemovalPolicy;
}

export class DynamoDbConstruct extends Construct {
  public readonly fraudRulesTable: dynamodb.Table;
  public readonly fraudAlertsTable: dynamodb.Table;
  public readonly encryptionKey: kms.Key;

  constructor(scope: Construct, id: string, props: DynamoDbConstructProps) {
    super(scope, id);

    const env = props.environment;
    const removalPolicy = props.removalPolicy ?? cdk.RemovalPolicy.RETAIN;

    // Create KMS key for DynamoDB encryption
    this.encryptionKey = new kms.Key(this, 'DynamoDbEncryptionKey', {
      enableKeyRotation: true,
      description: `KMS key for DynamoDB table encryption (${env})`,
      alias: `fraud-detection-${env}/dynamodb`,
      removalPolicy: removalPolicy,
    });

    // Fraud Rules Table with DynamoDB Streams enabled
    // V2: Updated schema to match local (removed GSIs)
    this.fraudRulesTable = new dynamodb.Table(this, 'FraudRulesTableV2', {
      tableName: `FraudRules-${env}`,
      partitionKey: {
        name: 'rule_id',
        type: dynamodb.AttributeType.STRING,
      },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      encryption: dynamodb.TableEncryption.CUSTOMER_MANAGED,
      encryptionKey: this.encryptionKey,
      pointInTimeRecovery: true,
      stream: dynamodb.StreamViewType.NEW_AND_OLD_IMAGES,
      removalPolicy: removalPolicy,
    });

    // No GSIs needed for FraudRules - matches local schema

    // Fraud Alerts Table for storing detected fraud
    // V2: Updated schema to match local (alert_id + created_at composite key, no GSIs)
    this.fraudAlertsTable = new dynamodb.Table(this, 'FraudAlertsTableV2', {
      tableName: `FraudAlerts-${env}`,
      partitionKey: {
        name: 'alert_id',
        type: dynamodb.AttributeType.STRING,
      },
      sortKey: {
        name: 'created_at',
        type: dynamodb.AttributeType.STRING,
      },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      encryption: dynamodb.TableEncryption.CUSTOMER_MANAGED,
      encryptionKey: this.encryptionKey,
      pointInTimeRecovery: true,
      timeToLiveAttribute: 'ttl',
      removalPolicy: removalPolicy,
    });

    // Outputs
    new cdk.CfnOutput(this, 'FraudRulesTableName', {
      value: this.fraudRulesTable.tableName,
      description: 'Fraud Rules DynamoDB Table Name',
    });

    new cdk.CfnOutput(this, 'FraudRulesStreamArn', {
      value: this.fraudRulesTable.tableStreamArn!,
      description: 'Fraud Rules DynamoDB Stream ARN',
    });

    new cdk.CfnOutput(this, 'FraudAlertsTableName', {
      value: this.fraudAlertsTable.tableName,
      description: 'Fraud Alerts DynamoDB Table Name',
    });
  }
}
