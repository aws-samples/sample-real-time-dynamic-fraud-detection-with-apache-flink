import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as msk from 'aws-cdk-lib/aws-msk';
import * as kms from 'aws-cdk-lib/aws-kms';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as cr from 'aws-cdk-lib/custom-resources';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';

export interface MskConstructProps {
  vpc: ec2.Vpc;
  securityGroup: ec2.SecurityGroup;
  environment: string;
  kafkaVersion?: string;
  numberOfBrokerNodes?: number;
  instanceType?: string;
  removalPolicy?: cdk.RemovalPolicy;
}

export class MskConstruct extends Construct {
  public readonly cluster: msk.CfnCluster;
  public readonly encryptionKey: kms.Key;
  public readonly bootstrapBrokers: string;
  public readonly clusterArn: string;



  constructor(scope: Construct, id: string, props: MskConstructProps) {
    super(scope, id);

    const env = props.environment;
    const removalPolicy = props.removalPolicy ?? cdk.RemovalPolicy.RETAIN;

    // Create KMS key for MSK encryption
    this.encryptionKey = new kms.Key(this, 'MskEncryptionKey', {
      enableKeyRotation: true,
      description: `KMS key for MSK cluster encryption (${env})`,
      alias: `fraud-detection-${env}/msk`,
      removalPolicy: removalPolicy,
    });

    // Get private subnets for MSK
    const privateSubnets = props.vpc.selectSubnets({
      subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
    });

    // Create MSK Cluster with Express brokers
    // Express brokers: use express.m7g.* instance types
    // Note: Express brokers do NOT support CloudWatch logging or storageMode parameter
    this.cluster = new msk.CfnCluster(this, 'FraudDetectionMskCluster', {
      clusterName: `fraud-detection-${env}`,
      kafkaVersion: props.kafkaVersion ?? '3.6.0',
      numberOfBrokerNodes: props.numberOfBrokerNodes ?? 3,
      
      brokerNodeGroupInfo: {
        // Express broker instance type (express.m7g.*)
        instanceType: props.instanceType ?? 'express.m7g.large',
        clientSubnets: privateSubnets.subnetIds,
        securityGroups: [props.securityGroup.securityGroupId],
      },

      // MSK Express brokers do NOT support custom configurations
      // They use default Kafka settings including auto.create.topics.enable=true
      // Topics will be created by the API's KafkaTopicInitializer or auto-created on first use

      // Encryption configuration
      encryptionInfo: {
        encryptionAtRest: {
          dataVolumeKmsKeyId: this.encryptionKey.keyId,
        },
        encryptionInTransit: {
          clientBroker: 'TLS',
          inCluster: true,
        },
      },

      // Client authentication - IAM auth for secure access
      clientAuthentication: {
        sasl: {
          iam: {
            enabled: true,
          },
        },
        unauthenticated: {
          enabled: false,
        },
      },

      // Enhanced monitoring
      enhancedMonitoring: 'PER_TOPIC_PER_BROKER',

      // Note: Express brokers do NOT support CloudWatch logging - removed loggingInfo
    });

    // Store cluster ARN
    this.clusterArn = this.cluster.attrArn;

    // Apply removal policy to MSK cluster
    this.cluster.applyRemovalPolicy(removalPolicy);

    // Custom Resource to get bootstrap brokers (Express brokers don't expose BootstrapBrokerStringSaslIam attribute)
    const getBootstrapBrokersRole = new iam.Role(this, 'GetBootstrapBrokersRole', {
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AWSLambdaBasicExecutionRole'),
      ],
    });

    getBootstrapBrokersRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: ['kafka:GetBootstrapBrokers'],
      resources: ['*'],
    }));

    const getBootstrapBrokers = new cr.AwsCustomResource(this, 'GetBootstrapBrokers', {
      onCreate: {
        service: 'Kafka',
        action: 'getBootstrapBrokers',
        parameters: {
          ClusterArn: this.cluster.attrArn,
        },
        physicalResourceId: cr.PhysicalResourceId.of('MskBootstrapBrokers'),
      },
      onUpdate: {
        service: 'Kafka',
        action: 'getBootstrapBrokers',
        parameters: {
          ClusterArn: this.cluster.attrArn,
        },
        physicalResourceId: cr.PhysicalResourceId.of('MskBootstrapBrokers'),
      },
      policy: cr.AwsCustomResourcePolicy.fromSdkCalls({
        resources: cr.AwsCustomResourcePolicy.ANY_RESOURCE,
      }),
      role: getBootstrapBrokersRole,
    });

    // Ensure Custom Resource waits for cluster to be created
    getBootstrapBrokers.node.addDependency(this.cluster);

    // Get the IAM auth bootstrap brokers from the Custom Resource
    this.bootstrapBrokers = getBootstrapBrokers.getResponseField('BootstrapBrokerStringSaslIam');

    // Outputs
    new cdk.CfnOutput(this, 'MskClusterArn', {
      value: this.cluster.attrArn,
      description: 'MSK Cluster ARN',
    });

    new cdk.CfnOutput(this, 'MskBootstrapBrokers', {
      value: this.bootstrapBrokers,
      description: 'MSK Bootstrap Brokers (IAM Auth)',
    });

    // CDK-nag suppressions
    NagSuppressions.addResourceSuppressions(this.cluster, [
      {
        id: 'AwsSolutions-MSK6',
        reason: 'MSK Express brokers do not support CloudWatch logging - this is an AWS limitation',
      },
    ]);

    NagSuppressions.addResourceSuppressions(getBootstrapBrokersRole, [
      {
        id: 'AwsSolutions-IAM4',
        reason: 'Lambda basic execution role is required for Custom Resource',
        appliesTo: ['Policy::arn:<AWS::Partition>:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'],
      },
      {
        id: 'AwsSolutions-IAM5',
        reason: 'GetBootstrapBrokers requires wildcard resource as cluster ARN is not known at policy creation time',
      },
    ], true);
  }
}
