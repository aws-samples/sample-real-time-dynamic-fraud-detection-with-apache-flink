import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as ecsPatterns from 'aws-cdk-lib/aws-ecs-patterns';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as kms from 'aws-cdk-lib/aws-kms';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';
import * as path from 'path';

export interface GeneratorConstructProps {
  vpc: ec2.Vpc;
  securityGroup: ec2.SecurityGroup;
  mskBootstrapBrokers: string;
  mskClusterArn: string;
  mskEncryptionKey: kms.Key;
  /**
   * Security groups allowed to access the Generator ALB (optional)
   * If not provided, defaults to 0.0.0.0/0
   */
  allowedSecurityGroups?: ec2.ISecurityGroup[];
}

export class GeneratorConstruct extends Construct {
  public readonly service: ecsPatterns.ApplicationLoadBalancedFargateService;
  public readonly generatorEndpoint: string;

  constructor(scope: Construct, id: string, props: GeneratorConstructProps) {
    super(scope, id);

    // Create ECS Cluster
    const cluster = new ecs.Cluster(this, 'GeneratorCluster', {
      vpc: props.vpc,
      clusterName: 'fraud-detection-generator-cluster',
      containerInsights: true,
    });

    // Create CloudWatch Log Group
    const logGroup = new logs.LogGroup(this, 'GeneratorLogGroup', {
      logGroupName: '/ecs/fraud-data-generator',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // Create Task Execution Role
    const executionRole = new iam.Role(this, 'GeneratorExecutionRole', {
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AmazonECSTaskExecutionRolePolicy'),
      ],
    });

    // Create Task Role with permissions
    const taskRole = new iam.Role(this, 'GeneratorTaskRole', {
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
    });

    // Grant MSK permissions for Kafka producer
    // Connect to cluster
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
    
    // Write to topics - use correct topic ARN format
    taskRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:CreateTopic',
        'kafka-cluster:DescribeTopic',
        'kafka-cluster:WriteData',
        'kafka-cluster:ReadData',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:topic/${clusterName}/${clusterUuid}/*`],
    }));
    
    // Access consumer groups - use correct group ARN format
    taskRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'kafka-cluster:AlterGroup',
        'kafka-cluster:DescribeGroup',
      ],
      resources: [`arn:aws:kafka:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:group/${clusterName}/${clusterUuid}/*`],
    }));
    
    props.mskEncryptionKey.grantDecrypt(taskRole);

    // Create Fargate Task Definition
    const taskDefinition = new ecs.FargateTaskDefinition(this, 'GeneratorTaskDef', {
      memoryLimitMiB: 2048, // Increased for Java + Kafka
      cpu: 1024,
      executionRole: executionRole,
      taskRole: taskRole,
    });

    // Build and add Generator container from source
    const generatorContainer = taskDefinition.addContainer('GeneratorContainer', {
      image: ecs.ContainerImage.fromAsset(path.join(__dirname, '../../../fraud-data-generator')),
      logging: ecs.LogDrivers.awsLogs({
        streamPrefix: 'generator',
        logGroup: logGroup,
      }),
      environment: {
        'SERVER_PORT': '8085',
        'KAFKA_BOOTSTRAP_SERVERS': props.mskBootstrapBrokers,
        'AWS_REGION': cdk.Aws.REGION,
        'SPRING_PROFILES_ACTIVE': 'aws',
      },
      healthCheck: {
        command: ['CMD-SHELL', 'curl -f http://localhost:8085/actuator/health || exit 1'],
        interval: cdk.Duration.seconds(30),
        timeout: cdk.Duration.seconds(10),
        retries: 5,
        startPeriod: cdk.Duration.seconds(120),
      },
    });

    generatorContainer.addPortMappings({
      containerPort: 8085,
      protocol: ecs.Protocol.TCP,
    });

    // Create Fargate Service with ALB
    this.service = new ecsPatterns.ApplicationLoadBalancedFargateService(this, 'GeneratorService', {
      cluster: cluster,
      taskDefinition: taskDefinition,
      desiredCount: 1,
      publicLoadBalancer: false, // Internal ALB
      openListener: false, // We'll configure security manually
      securityGroups: [props.securityGroup],
      taskSubnets: {
        subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
      },
      circuitBreaker: {
        rollback: true,
      },
      enableExecuteCommand: true,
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

    this.generatorEndpoint = this.service.loadBalancer.loadBalancerDnsName;

    // Outputs
    new cdk.CfnOutput(this, 'GeneratorEndpoint', {
      value: `http://${this.generatorEndpoint}`,
      description: 'Data Generator Endpoint',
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
        reason: 'Generator logs contain operational data and do not require additional encryption',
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
        reason: 'Internal ALB for generator does not require access logging',
      },
      {
        id: 'AwsSolutions-EC23',
        reason: 'Internal ALB security group is auto-created by ECS pattern',
      },
    ], true);
  }
}
