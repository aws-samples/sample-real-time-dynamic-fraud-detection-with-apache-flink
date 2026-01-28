import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';
import { NagSuppressions } from 'cdk-nag';

export interface NetworkConstructProps {
  maxAzs?: number;
}

export class NetworkConstruct extends Construct {
  public readonly vpc: ec2.Vpc;
  public readonly flinkSecurityGroup: ec2.SecurityGroup;
  public readonly mskSecurityGroup: ec2.SecurityGroup;
  public readonly generatorSecurityGroup: ec2.SecurityGroup;
  public readonly frontendSecurityGroup: ec2.SecurityGroup;
  public readonly albSecurityGroup: ec2.SecurityGroup;

  constructor(scope: Construct, id: string, props: NetworkConstructProps = {}) {
    super(scope, id);

    // Create VPC with public and private subnets
    this.vpc = new ec2.Vpc(this, 'FraudDetectionVpc', {
      maxAzs: props.maxAzs ?? 2,
      natGateways: 1,
      subnetConfiguration: [
        {
          cidrMask: 24,
          name: 'Public',
          subnetType: ec2.SubnetType.PUBLIC,
        },
        {
          cidrMask: 24,
          name: 'Private',
          subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
        },
        {
          cidrMask: 24,
          name: 'Isolated',
          subnetType: ec2.SubnetType.PRIVATE_ISOLATED,
        },
      ],
      // Enable VPC Flow Logs for security monitoring
      flowLogs: {
        'FlowLog': {
          trafficType: ec2.FlowLogTrafficType.ALL,
        },
      },
    });

    // ALB Security Group - for internal load balancers only
    // Note: Frontend has its own public ALB with IP restrictions
    this.albSecurityGroup = new ec2.SecurityGroup(this, 'AlbSecurityGroup', {
      vpc: this.vpc,
      description: 'Security group for internal Application Load Balancers',
      allowAllOutbound: true,
    });
    // Internal ALBs should only accept traffic from within VPC
    // Specific ingress rules will be added by constructs that use this SG

    // Frontend Security Group
    this.frontendSecurityGroup = new ec2.SecurityGroup(this, 'FrontendSecurityGroup', {
      vpc: this.vpc,
      description: 'Security group for Frontend EC2 instances',
      allowAllOutbound: true,
    });
    this.frontendSecurityGroup.addIngressRule(
      this.albSecurityGroup,
      ec2.Port.tcp(3000),
      'Allow traffic from ALB'
    );

    // MSK Security Group
    this.mskSecurityGroup = new ec2.SecurityGroup(this, 'MskSecurityGroup', {
      vpc: this.vpc,
      description: 'Security group for MSK cluster',
      allowAllOutbound: true,
    });

    // Flink Security Group
    this.flinkSecurityGroup = new ec2.SecurityGroup(this, 'FlinkSecurityGroup', {
      vpc: this.vpc,
      description: 'Security group for Flink application and API services',
      allowAllOutbound: true,
    });

    // Generator Security Group (same as Flink for simplicity)
    this.generatorSecurityGroup = this.flinkSecurityGroup;

    // Allow Flink to connect to MSK
    this.mskSecurityGroup.addIngressRule(
      this.flinkSecurityGroup,
      ec2.Port.tcp(9092),
      'Allow Flink to connect to MSK (plaintext)'
    );
    this.mskSecurityGroup.addIngressRule(
      this.flinkSecurityGroup,
      ec2.Port.tcp(9094),
      'Allow Flink to connect to MSK (TLS)'
    );
    this.mskSecurityGroup.addIngressRule(
      this.flinkSecurityGroup,
      ec2.Port.tcp(9098),
      'Allow Flink to connect to MSK (IAM auth)'
    );

    // Allow Frontend to connect to API
    this.flinkSecurityGroup.addIngressRule(
      this.frontendSecurityGroup,
      ec2.Port.tcp(8082),
      'Allow Frontend to connect to API'
    );

    // Add VPC Endpoints for AWS services (security best practice)
    this.vpc.addGatewayEndpoint('DynamoDbEndpoint', {
      service: ec2.GatewayVpcEndpointAwsService.DYNAMODB,
    });

    this.vpc.addGatewayEndpoint('S3Endpoint', {
      service: ec2.GatewayVpcEndpointAwsService.S3,
    });

    this.vpc.addInterfaceEndpoint('KmsEndpoint', {
      service: ec2.InterfaceVpcEndpointAwsService.KMS,
    });

    // ECR endpoints required for ECS tasks to pull images
    this.vpc.addInterfaceEndpoint('EcrEndpoint', {
      service: ec2.InterfaceVpcEndpointAwsService.ECR,
    });

    this.vpc.addInterfaceEndpoint('EcrDockerEndpoint', {
      service: ec2.InterfaceVpcEndpointAwsService.ECR_DOCKER,
    });

    // CloudWatch Logs endpoint for ECS task logs
    this.vpc.addInterfaceEndpoint('CloudWatchLogsEndpoint', {
      service: ec2.InterfaceVpcEndpointAwsService.CLOUDWATCH_LOGS,
    });

    // Suppress NAG warnings for valid security decisions
    NagSuppressions.addResourceSuppressions(this.albSecurityGroup, [
      {
        id: 'AwsSolutions-EC23',
        reason: 'ALB needs to accept traffic from the internet (0.0.0.0/0) for public-facing application',
      },
    ]);

    // Suppress validation failure for VPC endpoint security group (uses VPC CIDR reference)
    NagSuppressions.addResourceSuppressionsByPath(
      cdk.Stack.of(this),
      `${this.node.path}/FraudDetectionVpc/KmsEndpoint/SecurityGroup/Resource`,
      [
        {
          id: 'CdkNagValidationFailure',
          reason: 'VPC endpoint security group uses VPC CIDR reference which cannot be validated at synth time',
        },
      ]
    );
  }
}
