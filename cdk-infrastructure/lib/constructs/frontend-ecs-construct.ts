import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as ecsPatterns from 'aws-cdk-lib/aws-ecs-patterns';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';
import * as path from 'path';

export interface FrontendEcsConstructProps {
  vpc: ec2.Vpc;
  securityGroup: ec2.SecurityGroup;
  apiEndpoint: string;
  /**
   * Allowed IP CIDRs for security group ingress (optional)
   */
  allowedIpCidrs?: string[];
}

export class FrontendEcsConstruct extends Construct {
  public readonly service: ecsPatterns.ApplicationLoadBalancedFargateService;
  public readonly frontendUrl: string;

  constructor(scope: Construct, id: string, props: FrontendEcsConstructProps) {
    super(scope, id);

    // Create ECS Cluster (or reuse existing)
    const cluster = new ecs.Cluster(this, 'FrontendCluster', {
      vpc: props.vpc,
      clusterName: 'fraud-detection-frontend-cluster',
      containerInsights: true,
    });

    // Create CloudWatch Log Group
    const logGroup = new logs.LogGroup(this, 'FrontendLogGroup', {
      logGroupName: '/ecs/fraud-detection-frontend',
      retention: logs.RetentionDays.ONE_WEEK,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // Create Task Execution Role
    const executionRole = new iam.Role(this, 'FrontendExecutionRole', {
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AmazonECSTaskExecutionRolePolicy'),
      ],
    });

    // Create Task Definition
    const taskDefinition = new ecs.FargateTaskDefinition(this, 'FrontendTaskDef', {
      memoryLimitMiB: 512,
      cpu: 256,
      executionRole: executionRole,
    });

    // Add Frontend container
    const frontendContainer = taskDefinition.addContainer('FrontendContainer', {
      image: ecs.ContainerImage.fromAsset(path.join(__dirname, '../../../fraud-detection-frontend'), {
        platform: cdk.aws_ecr_assets.Platform.LINUX_AMD64,
      }),
      logging: ecs.LogDrivers.awsLogs({
        streamPrefix: 'frontend',
        logGroup: logGroup,
      }),
      environment: {
        'API_URL': `http://${props.apiEndpoint}`,
      },
      healthCheck: {
        command: ['CMD-SHELL', 'curl -f http://localhost:3000/health || exit 1'],
        interval: cdk.Duration.seconds(30),
        timeout: cdk.Duration.seconds(5),
        retries: 3,
        startPeriod: cdk.Duration.seconds(60),
      },
    });

    frontendContainer.addPortMappings({
      containerPort: 3000,
      protocol: ecs.Protocol.TCP,
    });

    // Create ALB Security Group that allows traffic from allowed IPs only
    const albSecurityGroup = new ec2.SecurityGroup(this, 'FrontendAlbSg', {
      vpc: props.vpc,
      description: 'Security group for Frontend ALB',
      allowAllOutbound: true,
    });

    // Add ingress rules based on allowed IPs
    if (props.allowedIpCidrs && props.allowedIpCidrs.length > 0) {
      console.log('✓ Frontend ALB restricted to specific IPs:', props.allowedIpCidrs);
      props.allowedIpCidrs.forEach((cidr) => {
        // Handle IPv4
        if (!cidr.includes(':')) {
          albSecurityGroup.addIngressRule(
            ec2.Peer.ipv4(cidr),
            ec2.Port.tcp(80),
            `Allow HTTP from ${cidr}`
          );
        } else {
          // Handle IPv6
          albSecurityGroup.addIngressRule(
            ec2.Peer.ipv6(cidr),
            ec2.Port.tcp(80),
            `Allow HTTP from ${cidr}`
          );
        }
      });
    } else {
      // Require allowedIpCidrs - fail deployment if not provided
      throw new Error(
        'allowedIpCidrs is required for security. ' +
        'Deploy with: npx cdk deploy -c allowedIps="YOUR_IP/32" ' +
        'Get your IP with: curl -s https://checkip.amazonaws.com'
      );
    }

    // Create Fargate Service with public ALB
    this.service = new ecsPatterns.ApplicationLoadBalancedFargateService(this, 'FrontendService', {
      cluster: cluster,
      taskDefinition: taskDefinition,
      desiredCount: 1,
      publicLoadBalancer: true,
      openListener: false, // Don't auto-add 0.0.0.0/0 rule
      securityGroups: [props.securityGroup],
      taskSubnets: {
        subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
      },
      circuitBreaker: {
        rollback: true,
      },
      minHealthyPercent: 100,
      maxHealthyPercent: 200,
    });

    // Manually configure ALB security group with our custom rules
    this.service.loadBalancer.addSecurityGroup(albSecurityGroup);
    
    // Allow traffic from ALB to ECS tasks
    props.securityGroup.connections.allowFrom(
      this.service.loadBalancer,
      ec2.Port.tcp(3000),
      'Allow ALB to reach ECS tasks'
    );

    // Configure health check
    this.service.targetGroup.configureHealthCheck({
      path: '/health',
      healthyHttpCodes: '200',
      interval: cdk.Duration.seconds(30),
      timeout: cdk.Duration.seconds(5),
    });

    this.frontendUrl = `http://${this.service.loadBalancer.loadBalancerDnsName}`;

    // Outputs
    new cdk.CfnOutput(this, 'FrontendUrl', {
      value: this.frontendUrl,
      description: 'Frontend Application URL',
    });

    // Suppress NAG warnings
    NagSuppressions.addResourceSuppressions(executionRole, [
      {
        id: 'AwsSolutions-IAM4',
        reason: 'Using AWS managed policy for ECS task execution is standard practice',
        appliesTo: ['Policy::arn:<AWS::Partition>:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy'],
      },
    ], true);

    NagSuppressions.addResourceSuppressions(logGroup, [
      {
        id: 'AwsSolutions-CWL2',
        reason: 'Frontend logs do not require additional encryption',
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
        reason: 'Demo application - ALB access logging not required',
      },
      {
        id: 'AwsSolutions-EC23',
        reason: 'Public ALB is intentional for frontend access',
      },
    ], true);

    NagSuppressions.addResourceSuppressions(albSecurityGroup, [
      {
        id: 'AwsSolutions-EC23',
        reason: 'Public ALB security group allows HTTP for frontend access',
      },
    ], true);
  }
}
