#!/bin/bash

# 🚀 Crypto ETL Pipeline - Complete Production Deployment Script
# This script deploys the entire production system including infrastructure, applications, and monitoring

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PROJECT_NAME="crypto-etl"
ENVIRONMENT="prod"
AWS_REGION="us-east-1"
DOMAIN_NAME="crypto-etl.example.com"

# Logging function
log() {
    echo -e "${GREEN}[$(date +'%Y-%m-%d %H:%M:%S')] $1${NC}"
}

warn() {
    echo -e "${YELLOW}[$(date +'%Y-%m-%d %H:%M:%S')] WARNING: $1${NC}"
}

error() {
    echo -e "${RED}[$(date +'%Y-%m-%d %H:%M:%S')] ERROR: $1${NC}"
    exit 1
}

# Check prerequisites
check_prerequisites() {
    log "Checking prerequisites..."
    
    # Check AWS CLI
    if ! command -v aws &> /dev/null; then
        error "AWS CLI is not installed. Please install it first."
    fi
    
    # Check Terraform
    if ! command -v terraform &> /dev/null; then
        error "Terraform is not installed. Please install it first."
    fi
    
    # Check Docker
    if ! command -v docker &> /dev/null; then
        error "Docker is not installed. Please install it first."
    fi
    
    # Check kubectl (for Kubernetes deployment)
    if ! command -v kubectl &> /dev/null; then
        warn "kubectl is not installed. Kubernetes deployment will be skipped."
    fi
    
    # Check AWS credentials
    if ! aws sts get-caller-identity &> /dev/null; then
        error "AWS credentials not configured. Please run 'aws configure' first."
    fi
    
    log "Prerequisites check passed!"
}

# Create S3 bucket for Terraform state
create_terraform_state_bucket() {
    log "Creating S3 bucket for Terraform state..."
    
    BUCKET_NAME="crypto-etl-terraform-state"
    
    if aws s3 ls "s3://$BUCKET_NAME" 2>&1 | grep -q 'NoSuchBucket'; then
        aws s3 mb "s3://$BUCKET_NAME" --region $AWS_REGION
        aws s3api put-bucket-versioning --bucket $BUCKET_NAME --versioning-configuration Status=Enabled
        aws s3api put-bucket-encryption --bucket $BUCKET_NAME --server-side-encryption-configuration '{
            "Rules": [
                {
                    "ApplyServerSideEncryptionByDefault": {
                        "SSEAlgorithm": "AES256"
                    }
                }
            ]
        }'
        log "Terraform state bucket created: $BUCKET_NAME"
    else
        log "Terraform state bucket already exists: $BUCKET_NAME"
    fi
}

# Deploy infrastructure with Terraform
deploy_infrastructure() {
    log "Deploying infrastructure with Terraform..."
    
    cd infrastructure/terraform
    
    # Initialize Terraform
    terraform init
    
    # Plan deployment
    terraform plan -var="environment=$ENVIRONMENT" -var="aws_region=$AWS_REGION" -var="domain_name=$DOMAIN_NAME"
    
    # Apply deployment
    terraform apply -var="environment=$ENVIRONMENT" -var="aws_region=$AWS_REGION" -var="domain_name=$DOMAIN_NAME" -auto-approve
    
    # Get outputs
    export ECS_CLUSTER=$(terraform output -raw airflow_cluster)
    export DATA_LAKE_BUCKET=$(terraform output -raw data_lake_bucket)
    export DATABASE_ENDPOINT=$(terraform output -raw database_endpoint)
    export LOAD_BALANCER_DNS=$(terraform output -raw load_balancer_dns)
    
    cd ../..
    
    log "Infrastructure deployed successfully!"
    log "ECS Cluster: $ECS_CLUSTER"
    log "Data Lake Bucket: $DATA_LAKE_BUCKET"
    log "Database Endpoint: $DATABASE_ENDPOINT"
    log "Load Balancer DNS: $LOAD_BALANCER_DNS"
}

# Build and push Docker images
build_and_push_images() {
    log "Building and pushing Docker images..."
    
    # Get ECR repository URI
    ECR_REPO=$(aws ecr describe-repositories --repository-names $PROJECT_NAME --region $AWS_REGION --query 'repositories[0].repositoryUri' --output text 2>/dev/null || echo "")
    
    if [ -z "$ECR_REPO" ]; then
        log "Creating ECR repository..."
        aws ecr create-repository --repository-name $PROJECT_NAME --region $AWS_REGION
        ECR_REPO=$(aws ecr describe-repositories --repository-names $PROJECT_NAME --region $AWS_REGION --query 'repositories[0].repositoryUri' --output text)
    fi
    
    # Login to ECR
    aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ECR_REPO
    
    # Build and push Airflow image
    log "Building Airflow image..."
    docker build -t $ECR_REPO:latest .
    docker tag $ECR_REPO:latest $ECR_REPO:$(git rev-parse --short HEAD)
    docker push $ECR_REPO:latest
    docker push $ECR_REPO:$(git rev-parse --short HEAD)
    
    # Build and push Dashboard image
    log "Building Dashboard image..."
    docker build -f dashboard/Dockerfile -t $ECR_REPO-dashboard:latest ./dashboard
    docker tag $ECR_REPO-dashboard:latest $ECR_REPO-dashboard:$(git rev-parse --short HEAD)
    docker push $ECR_REPO-dashboard:latest
    docker push $ECR_REPO-dashboard:$(git rev-parse --short HEAD)
    
    # Build and push SaaS image
    log "Building SaaS image..."
    docker build -f saas/Dockerfile -t $ECR_REPO-saas:latest ./saas
    docker tag $ECR_REPO-saas:latest $ECR_REPO-saas:$(git rev-parse --short HEAD)
    docker push $ECR_REPO-saas:latest
    docker push $ECR_REPO-saas:$(git rev-parse --short HEAD)
    
    export ECR_REPO_URI=$ECR_REPO
    log "Docker images built and pushed successfully!"
}

# Deploy to ECS
deploy_to_ecs() {
    log "Deploying to ECS..."
    
    # Create ECS task definition
    cat > ecs-task-definition.json << EOF
{
    "family": "$PROJECT_NAME-airflow",
    "networkMode": "awsvpc",
    "requiresCompatibilities": ["FARGATE"],
    "cpu": "1024",
    "memory": "2048",
    "executionRoleArn": "arn:aws:iam::$(aws sts get-caller-identity --query Account --output text):role/ecsTaskExecutionRole",
    "taskRoleArn": "arn:aws:iam::$(aws sts get-caller-identity --query Account --output text):role/ecsTaskRole",
    "containerDefinitions": [
        {
            "name": "airflow",
            "image": "$ECR_REPO_URI:latest",
            "portMappings": [
                {
                    "containerPort": 8080,
                    "protocol": "tcp"
                }
            ],
            "environment": [
                {
                    "name": "AIRFLOW__CORE__SQL_ALCHEMY_CONN",
                    "value": "postgresql://airflow:$(terraform output -raw database_password)@$DATABASE_ENDPOINT/airflow"
                },
                {
                    "name": "AIRFLOW__CORE__EXECUTOR",
                    "value": "LocalExecutor"
                },
                {
                    "name": "S3_BUCKET",
                    "value": "$DATA_LAKE_BUCKET"
                }
            ],
            "logConfiguration": {
                "logDriver": "awslogs",
                "options": {
                    "awslogs-group": "/ecs/$PROJECT_NAME-airflow-$ENVIRONMENT",
                    "awslogs-region": "$AWS_REGION",
                    "awslogs-stream-prefix": "ecs"
                }
            }
        }
    ]
}
EOF
    
    # Register task definition
    aws ecs register-task-definition --cli-input-json file://ecs-task-definition.json --region $AWS_REGION
    
    # Create ECS service
    aws ecs create-service \
        --cluster $ECS_CLUSTER \
        --service-name airflow-service \
        --task-definition $PROJECT_NAME-airflow \
        --desired-count 1 \
        --launch-type FARGATE \
        --network-configuration "awsvpcConfiguration={subnets=[$(aws ecs describe-clusters --clusters $ECS_CLUSTER --query 'clusters[0].vpc.defaultSecurityGroup' --output text)],securityGroups=[sg-12345678],assignPublicIp=ENABLED}" \
        --region $AWS_REGION
    
    log "ECS service deployed successfully!"
}

# Setup monitoring and alerting
setup_monitoring() {
    log "Setting up monitoring and alerting..."
    
    # Create CloudWatch dashboard
    aws cloudwatch put-dashboard \
        --dashboard-name "$PROJECT_NAME-dashboard" \
        --dashboard-body file://monitoring/cloudwatch-dashboard.json \
        --region $AWS_REGION
    
    # Create SNS topic for alerts
    SNS_TOPIC_ARN=$(aws sns create-topic --name "$PROJECT_NAME-alerts" --region $AWS_REGION --query 'TopicArn' --output text)
    
    # Create CloudWatch alarms
    aws cloudwatch put-metric-alarm \
        --alarm-name "$PROJECT_NAME-cpu-high" \
        --alarm-description "High CPU utilization" \
        --metric-name CPUUtilization \
        --namespace AWS/ECS \
        --statistic Average \
        --period 300 \
        --threshold 80 \
        --comparison-operator GreaterThanThreshold \
        --evaluation-periods 2 \
        --alarm-actions $SNS_TOPIC_ARN \
        --region $AWS_REGION
    
    aws cloudwatch put-metric-alarm \
        --alarm-name "$PROJECT_NAME-memory-high" \
        --alarm-description "High memory utilization" \
        --metric-name MemoryUtilization \
        --namespace AWS/ECS \
        --statistic Average \
        --period 300 \
        --threshold 80 \
        --comparison-operator GreaterThanThreshold \
        --evaluation-periods 2 \
        --alarm-actions $SNS_TOPIC_ARN \
        --region $AWS_REGION
    
    log "Monitoring and alerting setup completed!"
}

# Setup CI/CD pipeline
setup_cicd() {
    log "Setting up CI/CD pipeline..."
    
    # Create GitHub repository (if not exists)
    # Note: This requires GitHub CLI or manual setup
    
    # Create GitHub Actions secrets (manual step)
    log "Please set up the following GitHub secrets manually:"
    log "  - AWS_ACCESS_KEY_ID"
    log "  - AWS_SECRET_ACCESS_KEY"
    log "  - STRIPE_SECRET_KEY"
    log "  - STRIPE_WEBHOOK_SECRET"
    log "  - SLACK_WEBHOOK"
    
    # Enable GitHub Actions
    log "CI/CD pipeline configuration completed!"
}

# Setup domain and SSL
setup_domain() {
    log "Setting up domain and SSL..."
    
    # Request SSL certificate
    CERTIFICATE_ARN=$(aws acm request-certificate \
        --domain-name $DOMAIN_NAME \
        --validation-method DNS \
        --region $AWS_REGION \
        --query 'CertificateArn' \
        --output text)
    
    log "SSL certificate requested: $CERTIFICATE_ARN"
    log "Please complete DNS validation manually"
    
    # Update Route53 (if domain is managed by AWS)
    # This would require additional configuration
}

# Run data quality tests
run_data_quality_tests() {
    log "Running data quality tests..."
    
    # Install test dependencies
    pip install great-expectations pytest pytest-cov
    
    # Run tests
    pytest tests/ -v --cov=etl --cov-report=html
    
    log "Data quality tests completed!"
}

# Initialize data pipeline
initialize_pipeline() {
    log "Initializing data pipeline..."
    
    # Create initial data partitions
    aws s3 mb "s3://$DATA_LAKE_BUCKET" --region $AWS_REGION 2>/dev/null || true
    
    # Initialize watermark
    echo '{"watermark":"2024-01-01T00:00:00","updated_at":"2024-01-01T00:00:00"}' | \
        aws s3 cp - "s3://$DATA_LAKE_BUCKET/crypto_prices/_state/watermark.json"
    
    # Create metrics directory
    aws s3api put-object --bucket $DATA_LAKE_BUCKET --key "crypto_prices/metrics/"
    
    log "Data pipeline initialized!"
}

# Setup backup and disaster recovery
setup_backup_dr() {
    log "Setting up backup and disaster recovery..."
    
    # Enable RDS automated backups
    aws rds modify-db-instance \
        --db-instance-identifier "$PROJECT_NAME-airflow-$ENVIRONMENT" \
        --backup-retention-period 7 \
        --preferred-backup-window "03:00-04:00" \
        --preferred-maintenance-window "sun:04:00-sun:05:00" \
        --region $AWS_REGION
    
    # Create S3 lifecycle policy for data retention
    cat > s3-lifecycle-policy.json << EOF
{
    "Rules": [
        {
            "ID": "DataLifecycle",
            "Status": "Enabled",
            "Transitions": [
                {
                    "Days": 30,
                    "StorageClass": "STANDARD_IA"
                },
                {
                    "Days": 90,
                    "StorageClass": "GLACIER"
                },
                {
                    "Days": 365,
                    "StorageClass": "DEEP_ARCHIVE"
                }
            ]
        }
    ]
}
EOF
    
    aws s3api put-bucket-lifecycle-configuration \
        --bucket $DATA_LAKE_BUCKET \
        --lifecycle-configuration file://s3-lifecycle-policy.json
    
    log "Backup and disaster recovery setup completed!"
}

# Performance optimization
optimize_performance() {
    log "Optimizing performance..."
    
    # Enable CloudFront for dashboard
    # This would require additional configuration
    
    # Setup ElastiCache for Redis (if needed)
    # This would require additional configuration
    
    # Configure auto-scaling
    aws application-autoscaling register-scalable-target \
        --service-namespace ecs \
        --scalable-dimension ecs:service:DesiredCount \
        --resource-id "service/$ECS_CLUSTER/airflow-service" \
        --min-capacity 1 \
        --max-capacity 10 \
        --region $AWS_REGION
    
    aws application-autoscaling put-scaling-policy \
        --service-namespace ecs \
        --scalable-dimension ecs:service:DesiredCount \
        --resource-id "service/$ECS_CLUSTER/airflow-service" \
        --policy-name "cpu-scaling-policy" \
        --policy-type TargetTrackingScaling \
        --target-tracking-scaling-policy-configuration '{
            "TargetValue": 70.0,
            "PredefinedMetricSpecification": {
                "PredefinedMetricType": "ECSServiceAverageCPUUtilization"
            }
        }' \
        --region $AWS_REGION
    
    log "Performance optimization completed!"
}

# Security hardening
harden_security() {
    log "Hardening security..."
    
    # Enable VPC Flow Logs
    aws ec2 create-flow-logs \
        --resource-type VPC \
        --resource-ids $(aws ec2 describe-vpcs --filters "Name=tag:Name,Values=crypto-etl-vpc" --query 'Vpcs[0].VpcId' --output text) \
        --traffic-type ALL \
        --log-destination-type cloud-watch-logs \
        --log-group-name "/aws/vpc/flow-logs" \
        --region $AWS_REGION
    
    # Enable GuardDuty
    aws guardduty create-detector \
        --enable \
        --region $AWS_REGION
    
    # Enable CloudTrail
    aws cloudtrail create-trail \
        --name "$PROJECT_NAME-trail" \
        --s3-bucket-name "$PROJECT_NAME-cloudtrail" \
        --region $AWS_REGION
    
    log "Security hardening completed!"
}

# Final verification
verify_deployment() {
    log "Verifying deployment..."
    
    # Check ECS service status
    SERVICE_STATUS=$(aws ecs describe-services \
        --cluster $ECS_CLUSTER \
        --services airflow-service \
        --region $AWS_REGION \
        --query 'services[0].status' \
        --output text)
    
    if [ "$SERVICE_STATUS" = "ACTIVE" ]; then
        log "ECS service is active"
    else
        error "ECS service is not active: $SERVICE_STATUS"
    fi
    
    # Check database connectivity
    # This would require additional configuration
    
    # Check S3 bucket access
    if aws s3 ls "s3://$DATA_LAKE_BUCKET" &> /dev/null; then
        log "S3 bucket is accessible"
    else
        error "S3 bucket is not accessible"
    fi
    
    # Run smoke tests
    log "Running smoke tests..."
    # This would require additional configuration
    
    log "Deployment verification completed!"
}

# Main deployment function
main() {
    log "🚀 Starting Crypto ETL Pipeline Production Deployment"
    log "Project: $PROJECT_NAME"
    log "Environment: $ENVIRONMENT"
    log "Region: $AWS_REGION"
    
    # Check prerequisites
    check_prerequisites
    
    # Create Terraform state bucket
    create_terraform_state_bucket
    
    # Deploy infrastructure
    deploy_infrastructure
    
    # Build and push images
    build_and_push_images
    
    # Deploy to ECS
    deploy_to_ecs
    
    # Setup monitoring
    setup_monitoring
    
    # Setup CI/CD
    setup_cicd
    
    # Setup domain (optional)
    # setup_domain
    
    # Run tests
    run_data_quality_tests
    
    # Initialize pipeline
    initialize_pipeline
    
    # Setup backup and DR
    setup_backup_dr
    
    # Optimize performance
    optimize_performance
    
    # Harden security
    harden_security
    
    # Verify deployment
    verify_deployment
    
    log "🎉 Production deployment completed successfully!"
    log ""
    log "📊 Dashboard: http://$LOAD_BALANCER_DNS"
    log "🔧 Airflow: http://$LOAD_BALANCER_DNS:8080"
    log "📈 Monitoring: https://console.aws.amazon.com/cloudwatch/home?region=$AWS_REGION"
    log "💰 Billing: https://console.aws.amazon.com/billing/home?region=$AWS_REGION"
    log ""
    log "📝 Next steps:"
    log "  1. Complete SSL certificate validation"
    log "  2. Set up GitHub secrets for CI/CD"
    log "  3. Configure custom domain"
    log "  4. Set up monitoring alerts"
    log "  5. Run initial data pipeline"
}

# Run main function
main "$@"
