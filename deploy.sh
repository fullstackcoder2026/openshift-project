#!/bin/bash

###############################################################################
# OpenShift Microservices Deployment Script
# This script automates the deployment of 3 Spring Boot microservices
# with RabbitMQ, Kafka, and Solace integrations
###############################################################################

set -e

# Color codes for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Configuration
NAMESPACE="microservices-demo"
REGISTRY="your-registry.example.com"

print_info "Starting OpenShift Microservices Deployment..."

# Step 1: Check prerequisites
print_info "Checking prerequisites..."

if ! command -v oc &> /dev/null; then
    print_error "OpenShift CLI (oc) not found. Please install it first."
    exit 1
fi

if ! command -v kubectl &> /dev/null; then
    print_error "Kubernetes CLI (kubectl) not found. Please install it first."
    exit 1
fi

print_info "Prerequisites check passed."

# Step 2: Create namespace
print_info "Creating namespace: $NAMESPACE"
oc new-project $NAMESPACE || print_warning "Namespace $NAMESPACE already exists"

# Step 3: Create service accounts
print_info "Creating service accounts..."
oc create serviceaccount rabbitmq-service-sa -n $NAMESPACE || true
oc create serviceaccount kafka-service-sa -n $NAMESPACE || true
oc create serviceaccount solace-service-sa -n $NAMESPACE || true
oc create serviceaccount vault -n $NAMESPACE || true

# Grant view permissions
oc policy add-role-to-user view system:serviceaccount:$NAMESPACE:rabbitmq-service-sa
oc policy add-role-to-user view system:serviceaccount:$NAMESPACE:kafka-service-sa
oc policy add-role-to-user view system:serviceaccount:$NAMESPACE:solace-service-sa

print_info "Service accounts created successfully."

# Step 4: Generate SSL certificates
print_info "Generating SSL certificates..."
mkdir -p ssl-certs
cd ssl-certs

# Generate CA
openssl genrsa -out ca-key.pem 4096
openssl req -new -x509 -days 365 -key ca-key.pem -out ca-cert.pem \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=MyCA"

# Generate server certificate
openssl genrsa -out server-key.pem 4096
openssl req -new -key server-key.pem -out server-csr.pem \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=*.${NAMESPACE}.svc.cluster.local"

openssl x509 -req -days 365 -in server-csr.pem -CA ca-cert.pem \
  -CAkey ca-key.pem -CAcreateserial -out server-cert.pem

# Create PKCS12 keystore
openssl pkcs12 -export -in server-cert.pem -inkey server-key.pem \
  -out keystore.p12 -name server -password pass:changeit

# Create truststore
keytool -import -trustcacerts -alias ca -file ca-cert.pem \
  -keystore truststore.jks -storepass changeit -noprompt

cd ..

# Create Kubernetes secrets
print_info "Creating SSL secrets..."
oc create secret generic ssl-keystore \
  --from-file=keystore.p12=ssl-certs/keystore.p12 \
  --from-file=truststore.jks=ssl-certs/truststore.jks \
  -n $NAMESPACE || print_warning "SSL keystore secret already exists"

oc create secret generic ssl-passwords \
  --from-literal=keystore-password=changeit \
  --from-literal=truststore-password=changeit \
  -n $NAMESPACE || print_warning "SSL passwords secret already exists"

print_info "SSL certificates created successfully."

# Step 5: Deploy HashiCorp Vault
print_info "Deploying HashiCorp Vault..."
oc apply -f vault-deployment.yaml -n $NAMESPACE

# Wait for Vault to be ready
print_info "Waiting for Vault to be ready..."
oc wait --for=condition=ready pod -l app=vault --timeout=300s -n $NAMESPACE

print_info "Vault deployed successfully."

# Step 6: Initialize Vault
print_info "Initializing Vault..."
print_warning "Please run the vault-init job manually or follow the guide to initialize Vault."
print_warning "Command: oc apply -f vault-deployment.yaml (look for the Job section)"

# Step 7: Deploy Message Brokers
print_info "Deploying RabbitMQ..."
oc apply -f rabbitmq-deployment.yaml -n $NAMESPACE

print_info "Deploying Kafka (requires Strimzi operator)..."
print_warning "Please ensure Strimzi Kafka operator is installed first."
print_warning "Install with: oc create -f 'https://strimzi.io/install/latest?namespace=$NAMESPACE' -n $NAMESPACE"
# Uncomment the following line after installing Strimzi
# oc apply -f kafka-deployment.yaml -n $NAMESPACE

print_info "Deploying Solace..."
oc apply -f solace-deployment.yaml -n $NAMESPACE

# Wait for brokers to be ready
print_info "Waiting for message brokers to be ready..."
sleep 30

# Step 8: Configure Vault with secrets
print_info "Configuring Vault with secrets..."
print_warning "This step requires manual intervention. Please follow the guide to:"
print_warning "1. Port-forward to Vault: oc port-forward vault-0 8200:8200"
print_warning "2. Initialize and unseal Vault"
print_warning "3. Store secrets for each service"
print_warning "4. Configure Kubernetes authentication"
print_warning "5. Create policies and roles"

# Step 9: Build and deploy microservices
print_info "Building microservices..."
print_warning "Please build your Docker images and push to registry:"
print_warning "docker build -t $REGISTRY/rabbitmq-service:1.0 ./rabbitmq-service"
print_warning "docker build -t $REGISTRY/kafka-service:1.0 ./kafka-service"
print_warning "docker build -t $REGISTRY/solace-service:1.0 ./solace-service"
print_warning "docker push $REGISTRY/rabbitmq-service:1.0"
print_warning "docker push $REGISTRY/kafka-service:1.0"
print_warning "docker push $REGISTRY/solace-service:1.0"

# Update image registry in deployment files
print_info "Please update the image registry in deployment YAML files:"
print_warning "sed -i 's|your-registry|$REGISTRY|g' *-deployment.yaml"

# Deploy services
print_info "Deploying microservices..."
read -p "Have you updated the deployment YAML files with your registry? (yes/no): " answer
if [ "$answer" = "yes" ]; then
    oc apply -f rabbitmq-service-deployment.yaml -n $NAMESPACE
    oc apply -f kafka-service-deployment.yaml -n $NAMESPACE
    oc apply -f solace-service-deployment.yaml -n $NAMESPACE
    print_info "Microservices deployed successfully."
else
    print_warning "Skipping microservices deployment. Please deploy manually."
fi

# Step 10: Create routes
print_info "Creating OpenShift routes..."
oc create route edge rabbitmq-service-route \
  --service=rabbitmq-service \
  --port=8080 \
  -n $NAMESPACE || print_warning "Route already exists"

oc create route edge kafka-service-route \
  --service=kafka-service \
  --port=8081 \
  -n $NAMESPACE || print_warning "Route already exists"

oc create route edge solace-service-route \
  --service=solace-service \
  --port=8082 \
  -n $NAMESPACE || print_warning "Route already exists"

# Step 11: Display deployment status
print_info "Deployment Status:"
echo ""
print_info "Pods:"
oc get pods -n $NAMESPACE

echo ""
print_info "Services:"
oc get svc -n $NAMESPACE

echo ""
print_info "Routes:"
oc get routes -n $NAMESPACE

echo ""
print_info "Service Accounts:"
oc get sa -n $NAMESPACE

echo ""
print_info "================================================"
print_info "Deployment script completed!"
print_info "================================================"
echo ""
print_warning "Next steps:"
print_warning "1. Initialize and configure Vault (see DEPLOYMENT-GUIDE.md)"
print_warning "2. Build and push Docker images"
print_warning "3. Update image registry in deployment files"
print_warning "4. Verify all pods are running: oc get pods -n $NAMESPACE"
print_warning "5. Test the services using the routes"
echo ""
print_info "For detailed instructions, refer to DEPLOYMENT-GUIDE.md"
