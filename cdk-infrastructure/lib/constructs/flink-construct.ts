import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as kinesisanalyticsv2 from 'aws-cdk-lib/aws-kinesisanalyticsv2';
import * as s3assets from 'aws-cdk-lib/aws-s3-assets';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as kms from 'aws-cdk-lib/aws-kms';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';
import * as path from 'path';

export interface FlinkConstructProps {
  vpc: ec2.Vpc;
  securityGroup: ec2.SecurityGroup;
  environment: string;
  mskBootstrapBrokers: string;
  mskClusterArn: string;
  mskEncryptionKey: kms.Key;
  fraudRulesTable: dynamodb.Table;
  fraudAlertsTable: dynamodb.Table;
  dynamoDbEncryptionKey: kms.Key;
}

export class FlinkConstruct extends Construct {
  public readonly application: kinesisanalyticsv2.CfnApplication;
  public readonly flinkJarAsset: s3assets.Asset;
  public readonly applicationRole: iam.Role;

  constructor(scope: Construct, id: string, props: FlinkConstructProps) {
    super(scope, id);

    const env = props.environment;

    // Build Flink JAR using Maven in Docker - no pre-build required
    this.flinkJarAsset = new s3assets.Asset(this, 'FlinkJarAsset', {
      path: path.join(__dirname, '../../../fsi-streaming-project'),
      bundling: {
        image: cdk.DockerImage.fromRegistry('maven:3.9-eclipse-temurin-11'),
        command: [
          'bash', '-c', [
            'mkdir -p /tmp/.m2 /tmp/target',
            'cp -r /asset-input/* /tmp/',
            'cd /tmp',
            'mvn clean package -DskipTests -Dmaven.repo.local=/tmp/.m2 -q',
            'cp /tmp/target/fsi-streaming-project-1.0-SNAPSHOT.jar /asset-output/',
          ].join(' && '),
        ],
        user: 'root',
        outputType: cdk.BundlingOutput.SINGLE_FILE,
      },
    });

    // Create CloudWatch Log Group for Flink application
    const logGroup = new logs.LogGroup(this, 'FlinkLogGroup', {
      logGroupName: `/aws/kinesis-analytics/fraud-detection-flink-${env}`,
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const logStream = new logs.LogStream(this, 'FlinkLogStream', {
      logGroup: logGroup,
      logStreamName: `fraud-detection-app-${env}`,
    });

    // Create IAM role for Flink application
    this.applicationRole = new iam.Role(this, 'FlinkApplicationRole', {
      assumedBy: new iam.ServicePrincipal('kinesisanalytics.amazonaws.com'),
      description: 'IAM role for Managed Flink fraud detection application',
    });

    // S3 permissions for reading application JAR from CDK assets bucket
    this.flinkJarAsset.grantRead(this.applicationRole);
    
    // Explicit S3 permissions (Flink needs GetObject and GetObjectVersion)
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: ['s3:GetObject', 's3:GetObjectVersion'],
      resources: [`${this.flinkJarAsset.bucket.bucketArn}/*`],
    }));
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: ['s3:ListBucket', 's3:GetBucketLocation'],
      resources: [this.flinkJarAsset.bucket.bucketArn],
    }));

    // MSK permissions - Connect to cluster
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:Connect',
        'kafka-cluster:DescribeCluster',
        'kafka-cluster:AlterCluster',
        'kafka-cluster:DescribeClusterDynamicConfiguration',
      ],
      resources: [props.mskClusterArn],
    }));

    // Extract cluster name and UUID from ARN
    const clusterArnParts = cdk.Fn.split('/', props.mskClusterArn);
    const clusterName = cdk.Fn.select(1, clusterArnParts);
    const clusterUuid = cdk.Fn.select(2, clusterArnParts);

    // MSK permissions - Read/Write topics (correct ARN format)
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:CreateTopic',
        'kafka-cluster:DescribeTopic',
        'kafka-cluster:ReadData',
        'kafka-cluster:WriteData',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:topic/${clusterName}/${clusterUuid}/*`],
    }));

    // MSK permissions - Consumer groups (correct ARN format)
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:DescribeGroup',
        'kafka-cluster:AlterGroup',
        'kafka-cluster:DeleteGroup',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:group/${clusterName}/${clusterUuid}/*`],
    }));

    // DynamoDB permissions
    props.fraudRulesTable.grantReadData(this.applicationRole);
    props.fraudRulesTable.grantStreamRead(this.applicationRole);
    props.fraudAlertsTable.grantWriteData(this.applicationRole);

    // KMS permissions
    props.dynamoDbEncryptionKey.grantDecrypt(this.applicationRole);
    props.mskEncryptionKey.grantDecrypt(this.applicationRole);

    // CloudWatch Logs permissions
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: ['logs:DescribeLogGroups', 'logs:DescribeLogStreams', 'logs:PutLogEvents'],
      resources: [logGroup.logGroupArn, `${logGroup.logGroupArn}:*`],
    }));

    // VPC permissions for Flink
    this.applicationRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'ec2:DescribeVpcs',
        'ec2:DescribeSubnets',
        'ec2:DescribeSecurityGroups',
        'ec2:DescribeDhcpOptions',
        'ec2:CreateNetworkInterface',
        'ec2:CreateNetworkInterfacePermission',
        'ec2:DeleteNetworkInterface',
        'ec2:DescribeNetworkInterfaces',
      ],
      resources: ['*'],
    }));

    // Get private subnets for Flink VPC configuration
    const privateSubnets = props.vpc.selectSubnets({
      subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
    });

    // Create Managed Apache Flink application
    this.application = new kinesisanalyticsv2.CfnApplication(this, 'FraudDetectionFlinkApp', {
      applicationName: `fraud-detection-flink-${env}`,
      runtimeEnvironment: 'FLINK-1_20',
      serviceExecutionRole: this.applicationRole.roleArn,
      
      applicationConfiguration: {
        applicationCodeConfiguration: {
          codeContent: {
            s3ContentLocation: {
              bucketArn: this.flinkJarAsset.bucket.bucketArn,
              fileKey: this.flinkJarAsset.s3ObjectKey,
            },
          },
          codeContentType: 'ZIPFILE',
        },
        
        environmentProperties: {
          propertyGroups: [{
            propertyGroupId: 'FlinkApplicationProperties',
            propertyMap: {
              'kafka.bootstrap.servers': props.mskBootstrapBrokers,
              'kafka.topic.transactions': 'financial-transactions',
              'kafka.group.id': 'fraud-detection-group',
              'dynamodb.rules.table': props.fraudRulesTable.tableName,
              'dynamodb.rules.stream.arn': props.fraudRulesTable.tableStreamArn!,
              'dynamodb.alerts.table': props.fraudAlertsTable.tableName,
              'aws.region': cdk.Aws.REGION,
              'local.mode': 'false',
            },
          }],
        },

        flinkApplicationConfiguration: {
          parallelismConfiguration: {
            configurationType: 'CUSTOM',
            parallelism: 2,
            parallelismPerKpu: 1,
            autoScalingEnabled: true,
          },
          checkpointConfiguration: {
            configurationType: 'CUSTOM',
            checkpointingEnabled: true,
            checkpointInterval: 60000,
            minPauseBetweenCheckpoints: 5000,
          },
          monitoringConfiguration: {
            configurationType: 'CUSTOM',
            metricsLevel: 'APPLICATION',
            logLevel: 'INFO',
          },
        },

        vpcConfigurations: [{
          subnetIds: privateSubnets.subnetIds,
          securityGroupIds: [props.securityGroup.securityGroupId],
        }],
      },

      applicationDescription: 'Real-time fraud detection using Apache Flink',
    });

    // CloudWatch Logging for Flink - must depend on application being created first
    const flinkLogging = new kinesisanalyticsv2.CfnApplicationCloudWatchLoggingOption(this, 'FlinkLogging', {
      applicationName: this.application.ref,
      cloudWatchLoggingOption: {
        logStreamArn: `arn:aws:logs:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:log-group:${logGroup.logGroupName}:log-stream:${logStream.logStreamName}`,
      },
    });
    flinkLogging.addDependency(this.application);

    // Outputs
    new cdk.CfnOutput(this, 'FlinkApplicationName', {
      value: this.application.ref,
      description: 'Flink Application Name',
    });

    new cdk.CfnOutput(this, 'FlinkJarLocation', {
      value: this.flinkJarAsset.s3ObjectUrl,
      description: 'S3 location of Flink JAR',
    });

    // Suppress NAG warnings
    NagSuppressions.addResourceSuppressions(this.applicationRole, [{
      id: 'AwsSolutions-IAM5',
      reason: 'Flink requires broad EC2 permissions for VPC networking and MSK topic access with wildcards',
      appliesTo: ['Resource::*', 'Action::kafka-cluster:*Topic*'],
    }], true);

    NagSuppressions.addResourceSuppressions(logGroup, [{
      id: 'AwsSolutions-CWL2',
      reason: 'Flink application logs contain operational data and do not require additional encryption',
    }]);
  }
}
