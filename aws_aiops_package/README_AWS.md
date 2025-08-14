# Predictive AIOps on AWS — Deploy Guide

## 1) Build the Lambda container
```bash
export REGION=us-east-1
export ACC_ID=$(aws sts get-caller-identity --query Account --output text)
export PROJECT=aiops-demo
export ECR_REPO=${PROJECT}-lambda

aws ecr create-repository --repository-name $ECR_REPO
ECR_URI=$ACC_ID.dkr.ecr.$REGION.amazonaws.com/$ECR_REPO
aws ecr get-login-password --region $REGION | docker login --username AWS --password-stdin $ECR_URI

docker build -t $ECR_REPO .
docker tag $ECR_REPO:latest $ECR_URI:latest
docker push $ECR_URI:latest
```
## 2) Create infra (S3, Kinesis, DDB, SNS, IAM, Lambda)
Use the **AWS_Implementation_Steps_Predictive_AIOps.txt** you already downloaded. Set env vars:
- `OUT_BUCKET` (S3 output), `ARTIFACTS_BUCKET` (optional), `SNS_TOPIC_ARN`, `DDB_TABLE`
- `ERROR_THRESHOLD` (default 3), `WINDOW_SECONDS` (default 30)

## 3) Wire Kinesis event source
Create the Lambda event source mapping to the Kinesis stream (as in the runbook).

## 4) Test
Put sample log lines to Kinesis (base64-encoded). Check:
- Lambda logs (`aws logs tail /aws/lambda/<func> --follow`)
- S3 output folder for `anomalies/`
- Email from SNS topic
