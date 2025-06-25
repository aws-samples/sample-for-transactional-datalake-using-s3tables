#!/bin/bash

# Enable Amazon S3 Tables Integration with Lake Formation
# Based on: https://docs.aws.amazon.com/lake-formation/latest/dg/enable-s3-tables-catalog-integration.html

set -e

# Configuration variables
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region)
TABLE_BUCKET_NAME="streamtablebucket"
NAMESPACE="analytics"
ROLE_NAME="S3TablesRoleForLakeFormation"

echo "Enabling S3 Tables Integration for Account: $ACCOUNT_ID in Region: $REGION"

# Step 0: Create LakeFormationDataAccessRole if it doesn't exist
echo "Step 0: Checking/Creating LakeFormationDataAccessRole..."
if ! aws iam get-role --role-name $ROLE_NAME >/dev/null 2>&1; then
    echo "Creating IAM role: $ROLE_NAME"
    
    # Create trust policy
    cat > /tmp/trust-policy.json << EOF
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "Service": "lakeformation.amazonaws.com"
            },
            "Action": [
                "sts:AssumeRole",
                "sts:SetSourceIdentity",
                "sts:SetContext"
            ]
        }
    ]
}
EOF

    # Create the role
    aws iam create-role \
        --role-name $ROLE_NAME \
        --assume-role-policy-document file:///tmp/trust-policy.json
    
    # Create and attach policy for S3 Tables access
    cat > /tmp/s3tables-policy.json << EOF
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "LakeFormationPermissionsForS3ListTableBucket",
            "Effect": "Allow",
            "Action": [
                "s3tables:ListTableBuckets"
            ],
            "Resource": [
                "*"
            ]
        },
        {
            "Sid": "LakeFormationDataAccessPermissionsForS3TableBucket",
            "Effect": "Allow",
            "Action": [
                "s3tables:CreateTableBucket",
                "s3tables:GetTableBucket",
                "s3tables:CreateNamespace",
                "s3tables:GetNamespace",
                "s3tables:ListNamespaces",
                "s3tables:DeleteNamespace",
                "s3tables:DeleteTableBucket",
                "s3tables:CreateTable",
                "s3tables:DeleteTable",
                "s3tables:GetTable",
                "s3tables:ListTables",
                "s3tables:RenameTable",
                "s3tables:UpdateTableMetadataLocation",
                "s3tables:GetTableMetadataLocation",
                "s3tables:GetTableData",
                "s3tables:PutTableData"
            ],
            "Resource": [
                "arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/*"
            ]
        }
    ]
}
EOF

    aws iam put-role-policy \
        --role-name $ROLE_NAME \
        --policy-name S3TablesAccess \
        --policy-document file:///tmp/s3tables-policy.json
    
    echo "✓ IAM role $ROLE_NAME created successfully"
    
    # Wait for role to be available
    sleep 10
else
    echo "✓ IAM role $ROLE_NAME already exists"
fi

# Step 1: Check if S3 Tables catalog is already registered
echo "Step 1: Checking if S3 Tables catalog is already registered..."
if aws lakeformation describe-resource --resource-arn "arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/*" >/dev/null 2>&1; then
    echo "✓ S3 Tables catalog already registered"
else
    echo "Registering S3 Tables catalog as Lake Formation Data Location..."
    aws lakeformation register-resource \
      --resource-arn "arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/*" \
      --role-arn "arn:aws:iam::${ACCOUNT_ID}:role/${ROLE_NAME}" \
      --with-federation \
      --with-privileged-access
    
    echo "✓ S3 Tables catalog registered successfully"
fi

# Step 2: Check if federated catalog already exists
echo "Step 2: Checking if federated catalog exists..."
if aws glue get-catalogs --query "CatalogList[?Name=='s3tablescatalog']" --output text | grep -q "s3tablescatalog"; then
    echo "✓ Federated catalog 's3tablescatalog' already exists"
else
    echo "Creating federated catalog..."
    cat > /tmp/catalog-input.json << EOF
{
   "Name": "s3tablescatalog",
   "CatalogInput" : {
      "FederatedCatalog": {
         "Identifier": "arn:aws:s3tables:${REGION}:${ACCOUNT_ID}:bucket/*",
         "ConnectionName": "aws:s3tables"
      },
      "CreateDatabaseDefaultPermissions": [],
      "CreateTableDefaultPermissions": []
   }
}
EOF

    aws glue create-catalog --cli-input-json file:///tmp/catalog-input.json
    echo "✓ Federated catalog 's3tablescatalog' created successfully"
fi

# Cleanup temp files
rm -f /tmp/catalog-input.json /tmp/trust-policy.json /tmp/s3tables-policy.json

echo "✓ S3 Tables Integration with Lake Formation enabled successfully!"
echo ""