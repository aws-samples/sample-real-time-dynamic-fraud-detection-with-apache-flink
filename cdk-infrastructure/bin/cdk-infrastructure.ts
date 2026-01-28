#!/usr/bin/env node
import 'source-map-support/register';
import * as cdk from 'aws-cdk-lib';
import { FraudDetectionStack } from '../lib/fraud-detection-stack';
import { AwsSolutionsChecks, HIPAASecurityChecks, NIST80053R5Checks, NagSuppressions } from 'cdk-nag';
import { Aspects } from 'aws-cdk-lib';

const app = new cdk.App();

// Get environment from context or default to 'dev'
const environment = app.node.tryGetContext('environment') ?? 'dev';
const certificateArn = app.node.tryGetContext('certificateArn');
const complianceProfile = app.node.tryGetContext('compliance') ?? 'aws-solutions';

// Get allowed IP addresses from context (comma-separated CIDR notation)
// Example: npx cdk deploy -c allowedIps="203.0.113.5/32,10.0.0.0/8"
const allowedIpsContext = app.node.tryGetContext('allowedIps');
const allowedIpCidrs = allowedIpsContext 
  ? allowedIpsContext.split(',').map((ip: string) => ip.trim())
  : undefined;

// Create the main stack
const stack = new FraudDetectionStack(app, `FraudDetection-${environment}`, {
  env: {
    account: process.env.CDK_DEFAULT_ACCOUNT,
    region: process.env.CDK_DEFAULT_REGION ?? 'eu-west-1',
  },
  environment: environment,
  allowedIpCidrs: allowedIpCidrs,
  description: `Fraud Detection System - ${environment} environment`,
});

// Apply security checks based on compliance profile
// Available profiles: aws-solutions, hipaa, nist, all
switch (complianceProfile) {
  case 'hipaa':
    Aspects.of(app).add(new HIPAASecurityChecks({ verbose: true }));
    break;
  case 'nist':
    Aspects.of(app).add(new NIST80053R5Checks({ verbose: true }));
    break;
  case 'all':
    // Apply all compliance frameworks for maximum security coverage
    Aspects.of(app).add(new AwsSolutionsChecks({ verbose: true }));
    Aspects.of(app).add(new HIPAASecurityChecks({ verbose: true }));
    Aspects.of(app).add(new NIST80053R5Checks({ verbose: true }));
    break;
  default:
    // Default: AWS Solutions checks
    Aspects.of(app).add(new AwsSolutionsChecks({ verbose: true }));
}

// Stack-level suppressions for acceptable patterns
NagSuppressions.addStackSuppressions(stack, [
  {
    id: 'AwsSolutions-IAM5',
    reason: 'Some wildcard permissions are required for service integrations (MSK topics, EC2 networking)',
  },
  {
    id: 'AwsSolutions-VPC7',
    reason: 'VPC Flow Logs are enabled in the NetworkConstruct',
  },
  // HIPAA suppressions
  {
    id: 'HIPAA.Security-IAMNoInlinePolicy',
    reason: 'Inline policies are used for specific resource-level permissions',
  },
  // NIST suppressions
  {
    id: 'NIST.800.53.R5-IAMNoInlinePolicy',
    reason: 'Inline policies are used for specific resource-level permissions',
  },
]);

app.synth();
