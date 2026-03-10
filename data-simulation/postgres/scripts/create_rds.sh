#!/bin/bash
# Usage: bash create_rds.sh <PASSWORD>
# Creates RDS instance, waits for it, then imports all data

PASSWORD=$1

if [ -z "$PASSWORD" ]; then
    echo "Please provide a password: bash create_rds.sh <PASSWORD>"
    exit 1
fi

DB_ID="student-performance-db"

echo "Creating RDS instance..."
aws rds create-db-instance \
  --db-instance-identifier $DB_ID \
  --db-instance-class db.t3.micro \
  --engine postgres \
  --master-username postgres \
  --master-user-password $PASSWORD \
  --allocated-storage 20 \
  --publicly-accessible \
  --no-multi-az \
  --no-cli-pager

echo "Waiting for RDS to be available (this takes 5-10 minutes)..."
aws rds wait db-instance-available \
  --db-instance-identifier $DB_ID

echo "Getting endpoint..."
ENDPOINT=$(aws rds describe-db-instances \
  --db-instance-identifier $DB_ID \
  --query 'DBInstances[0].Endpoint.Address' \
  --output text \
  --no-cli-pager)

echo "RDS is ready at: $ENDPOINT"

echo "Opening port 5432 in security group..."
SG_ID=$(aws rds describe-db-instances \
  --db-instance-identifier $DB_ID \
  --query 'DBInstances[0].VpcSecurityGroups[0].VpcSecurityGroupId' \
  --output text \
  --no-cli-pager)

MY_IP=$(curl -s https://checkip.amazonaws.com)

aws ec2 authorize-security-group-ingress \
  --group-id $SG_ID \
  --protocol tcp \
  --port 5432 \
  --cidr $MY_IP/32 \
  --no-cli-pager

echo "Running database setup..."
export PGPASSWORD=$PASSWORD
bash setup_rds.sh $ENDPOINT

echo "All done. Endpoint: $ENDPOINT"