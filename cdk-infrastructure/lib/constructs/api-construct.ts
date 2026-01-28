import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as ecsPatterns from 'aws-cdk-lib/aws-ecs-patterns';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as kms from 'aws-cdk-lib/aws-kms';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';
import * as path from 'path';

export interface ApiConstructProps {
  vpc: ec2.Vpc;
  securityGroup: ec2.SecurityGroup;
  fraudRulesTable: dynamodb.Table;
  fraudAlertsTable: dynamodb.Table;
  dynamoDbEncryptionKey: kms.Key;
  mskBootstrapBrokers: string;
  mskClusterArn: string;
  mskEncryptionKey: kms.Key;
  generatorEndpoint: string;
  /**
   * Security groups allowed to access the API ALB (optional)
   * If not provided, defaults to 0.0.0.0/0
   */
  allowedSecurityGroups?: ec2.ISecurityGroup[];
}

export class ApiConstruct extends Construct {
  public readonly service: ecsPatterns.ApplicationLoadBalancedFargateService;
  public readonly apiEndpoint: string;

  constructor(scope: Construct, id: string, props: ApiConstructProps) {
    super(scope, id);

    // Create ECS Cluster
    const cluster = new ecs.Cluster(this, 'ApiCluster', {
      vpc: props.vpc,
      clusterName: 'fraud-detection-api-cluster',
      containerInsights: true,
    });

    // Create CloudWatch Log Group
    const logGroup = new logs.LogGroup(this, 'ApiLogGroup', {
      logGroupName: '/ecs/fraud-detection-api',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // Create Task Execution Role
    const executionRole = new iam.Role(this, 'ApiExecutionRole', {
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AmazonECSTaskExecutionRolePolicy'),
      ],
    });

    // Create Task Role with permissions
    const taskRole = new iam.Role(this, 'ApiTaskRole', {
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
    });

    // Grant DynamoDB permissions
    props.fraudRulesTable.grantReadWriteData(taskRole);
    props.fraudAlertsTable.grantReadWriteData(taskRole);
    props.dynamoDbEncryptionKey.grantEncryptDecrypt(taskRole);

    // Grant MSK permissions for Kafka producer and topic management
    taskRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:Connect',
        'kafka-cluster:DescribeCluster',
        'kafka-cluster:DescribeClusterDynamicConfiguration',
      ],
      resources: [props.mskClusterArn],
    }));
    
    // Extract cluster name and UUID from ARN: arn:aws:kafka:region:account:cluster/name/uuid
    const clusterArnParts = cdk.Fn.split('/', props.mskClusterArn);
    const clusterName = cdk.Fn.select(1, clusterArnParts);
    const clusterUuid = cdk.Fn.select(2, clusterArnParts);
    
    taskRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:CreateTopic',
        'kafka-cluster:DescribeTopic',
        'kafka-cluster:AlterTopic',
        'kafka-cluster:DeleteTopic',
        'kafka-cluster:WriteData',
        'kafka-cluster:ReadData',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:topic/${clusterName}/${clusterUuid}/*`],
    }));
    
    taskRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:DescribeGroup',
        'kafka-cluster:AlterGroup',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:group/${clusterName}/${clusterUuid}/*`],
    }));
    props.mskEncryptionKey.grantDecrypt(taskRole);

    // Create Fargate Task Definition
    const taskDefinition = new ecs.FargateTaskDefinition(this, 'ApiTaskDef', {
      memoryLimitMiB: 1024,
      cpu: 512,
      executionRole: executionRole,
      taskRole: taskRole,
    });

    // Build and add API container from source
    const apiContainer = taskDefinition.addContainer('ApiContainer', {
      image: ecs.ContainerImage.fromAsset(path.join(__dirname, '../../../fraud-detection-api'), {
        buildArgs: {},
      }),
      logging: ecs.LogDrivers.awsLogs({
        streamPrefix: 'api',
        logGroup: logGroup,
      }),
      environment: {
        'SERVER_PORT': '8082',
        'AWS_REGION': cdk.Aws.REGION,
        'DYNAMODB_RULES_TABLE': props.fraudRulesTable.tableName,
        'DYNAMODB_ALERTS_TABLE': props.fraudAlertsTable.tableName,
        'KAFKA_BOOTSTRAP_SERVERS': props.mskBootstrapBrokers,
        'SPRING_PROFILES_ACTIVE': 'aws',
        // Spring Boot property format for DynamoDB table name
        'DYNAMODB_RULES-TABLE': props.fraudRulesTable.tableName,
        // Generator service URL for proxying requests
        'GENERATOR_URL': `http://${props.generatorEndpoint}`,
      },
      healthCheck: {
        command: ['CMD-SHELL', 'curl -f http://localhost:8082/actuator/health || exit 1'],
        interval: cdk.Duration.seconds(30),
        timeout: cdk.Duration.seconds(10),
        retries: 5,
        startPeriod: cdk.Duration.seconds(120), // Give Spring Boot more time to start
      },
    });

    apiContainer.addPortMappings({
      containerPort: 8082,
      protocol: ecs.Protocol.TCP,
    });

    // Create Fargate Service with ALB
    this.service = new ecsPatterns.ApplicationLoadBalancedFargateService(this, 'ApiService', {
      cluster: cluster,
      taskDefinition: taskDefinition,
      desiredCount: 2,
      publicLoadBalancer: false,
      openListener: false, // We'll configure security manually
      securityGroups: [props.securityGroup],
      taskSubnets: {
        subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
      },
      circuitBreaker: {
        rollback: true,
      },
      enableExecuteCommand: true,
      minHealthyPercent: 100,
      maxHealthyPercent: 200,
    });

    // Configure ALB security - only allow from specified security groups or VPC
    if (props.allowedSecurityGroups && props.allowedSecurityGroups.length > 0) {
      props.allowedSecurityGroups.forEach(sg => {
        this.service.loadBalancer.connections.allowFrom(
          sg,
          ec2.Port.tcp(80),
          `Allow HTTP from ${sg.securityGroupId}`
        );
      });
    } else {
      // Fallback: allow from VPC CIDR
      this.service.loadBalancer.connections.allowFrom(
        ec2.Peer.ipv4(props.vpc.vpcCidrBlock),
        ec2.Port.tcp(80),
        'Allow HTTP from VPC'
      );
    }

    // Configure health check
    this.service.targetGroup.configureHealthCheck({
      path: '/actuator/health',
      healthyHttpCodes: '200',
      interval: cdk.Duration.seconds(30),
      timeout: cdk.Duration.seconds(5),
    });

    // Configure auto scaling
    const scaling = this.service.service.autoScaleTaskCount({
      minCapacity: 2,
      maxCapacity: 6,
    });

    scaling.scaleOnCpuUtilization('CpuScaling', {
      targetUtilizationPercent: 70,
      scaleInCooldown: cdk.Duration.minutes(5),
      scaleOutCooldown: cdk.Duration.minutes(2),
    });

    this.apiEndpoint = this.service.loadBalancer.loadBalancerDnsName;

    // Outputs
    new cdk.CfnOutput(this, 'ApiEndpoint', {
      value: `http://${this.apiEndpoint}`,
      description: 'Fraud Detection API Endpoint',
    });

    // Suppress NAG warnings
    NagSuppressions.addResourceSuppressions(executionRole, [
      {
        id: 'AwsSolutions-IAM4',
        reason: 'Using AWS managed policy for ECS task execution is standard practice',
        appliesTo: ['Policy::arn:<AWS::Partition>:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy'],
      },
    ], true);

    NagSuppressions.addResourceSuppressions(taskRole, [
      {
        id: 'AwsSolutions-IAM5',
        reason: 'MSK topic access requires wildcard for topic names',
      },
    ], true);

    NagSuppressions.addResourceSuppressions(logGroup, [
      {
        id: 'AwsSolutions-CWL2',
        reason: 'API logs contain operational data and do not require additional encryption',
      },
    ]);

    NagSuppressions.addResourceSuppressions(taskDefinition, [
      {
        id: 'AwsSolutions-ECS2',
        reason: 'Environment variables contain non-sensitive configuration values',
      },
    ], true);

    NagSuppressions.addResourceSuppressions(this.service, [
      {
        id: 'AwsSolutions-ELB2',
        reason: 'Internal ALB for API does not require access logging',
      },
      {
        id: 'AwsSolutions-EC23',
        reason: 'Internal ALB security group is auto-created by ECS pattern and is not public-facing',
      },
    ], true);
  }
}
