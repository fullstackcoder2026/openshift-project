# OpenShift Microservices with Messaging Integration

A comprehensive solution for deploying 3 Spring Boot microservices on OpenShift with RabbitMQ, Kafka, and Solace messaging systems, integrated with HashiCorp Vault, SSL/TLS, and Kubernetes service accounts.

## 🏗️ Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    OpenShift Cluster                             │
│                                                                  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │  RabbitMQ    │  │    Kafka     │  │   Solace     │         │
│  │  Service     │  │   Service    │  │  Service     │         │
│  │  (Port 8080) │  │  (Port 8081) │  │ (Port 8082)  │         │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘         │
│         │                  │                  │                  │
│         ├──────────────────┼──────────────────┤                  │
│         │                  │                  │                  │
│  ┌──────▼───────┐  ┌──────▼───────┐  ┌──────▼───────┐         │
│  │  RabbitMQ    │  │    Kafka     │  │   Solace     │         │
│  │   Broker     │  │   Cluster    │  │   Broker     │         │
│  └──────────────┘  └──────────────┘  └──────────────┘         │
│                                                                  │
│  ┌────────────────────────────────────────────────────┐        │
│  │           HashiCorp Vault (Secrets)                │        │
│  │  - DB Credentials  - Message Broker Configs        │        │
│  │  - API Keys        - SSL Certificates              │        │
│  └────────────────────────────────────────────────────┘        │
│                                                                  │
│  ┌────────────────────────────────────────────────────┐        │
│  │              OAuth2 / JWT Authentication           │        │
│  └────────────────────────────────────────────────────┘        │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

## 📋 Features

- ✅ **3 Spring Boot Microservices** - Each integrated with different messaging systems
- ✅ **Message Brokers**:
  - RabbitMQ (AMQP protocol)
  - Apache Kafka (Event streaming)
  - Solace (Enterprise messaging)
- ✅ **Security**:
  - HashiCorp Vault integration for secrets management
  - Kubernetes service accounts
  - SSL/TLS encryption
  - OAuth2/JWT authentication
- ✅ **Production-Ready**:
  - Health checks (liveness & readiness probes)
  - Metrics (Prometheus integration)
  - Auto-scaling (HPA)
  - Pod disruption budgets
  - Resource limits and requests

## 🚀 Quick Start

### Prerequisites

1. OpenShift cluster access
2. `oc` CLI installed
3. `kubectl` CLI installed
4. Docker/Podman for building images
5. Maven for building Spring Boot applications

### Installation Steps

1. **Clone and Navigate**:
   ```bash
   cd openshift-microservices-project
   ```

2. **Review the Deployment Guide**:
   ```bash
   cat DEPLOYMENT-GUIDE.md
   ```

3. **Run Automated Deployment**:
   ```bash
   ./deploy.sh
   ```

4. **Manual Steps** (follow the guide for):
   - Vault initialization and unsealing
   - Storing secrets in Vault
   - Building and pushing Docker images
   - Configuring OAuth2/JWT provider

## 📁 Project Structure

```
openshift-microservices-project/
├── DEPLOYMENT-GUIDE.md              # Comprehensive deployment guide
├── README.md                        # This file
├── deploy.sh                        # Automated deployment script
├── rabbitmq-service-deployment.yaml # RabbitMQ service K8s manifest
├── kafka-service-deployment.yaml    # Kafka service K8s manifest
├── solace-service-deployment.yaml   # Solace service K8s manifest
├── rabbitmq-deployment.yaml         # RabbitMQ broker deployment
├── kafka-deployment.yaml            # Kafka cluster deployment
├── solace-deployment.yaml           # Solace broker deployment
├── vault-deployment.yaml            # HashiCorp Vault deployment
├── rabbitmq-service-code.java       # RabbitMQ service source code
├── kafka-service-code.java          # Kafka service source code
└── solace-service-code.java         # Solace service source code
```

## 🔧 Configuration

### Service Ports

| Service | Port | Protocol |
|---------|------|----------|
| RabbitMQ Service | 8080 | HTTPS |
| Kafka Service | 8081 | HTTPS |
| Solace Service | 8082 | HTTPS |
| RabbitMQ Broker | 5672 | AMQP |
| Kafka Broker | 9092 | Kafka |
| Solace Broker | 55555 | SMF |
| Vault | 8200 | HTTP |

### Environment Variables

Each service requires the following environment variables:
- `VAULT_ADDR` - Vault server address
- `KEYSTORE_PASSWORD` - SSL keystore password
- `TRUSTSTORE_PASSWORD` - SSL truststore password
- `SPRING_PROFILES_ACTIVE` - Active Spring profile (kubernetes)

## 🔐 Security Configuration

### Vault Integration

Each service authenticates with Vault using Kubernetes service accounts:

```yaml
spring:
  cloud:
    vault:
      authentication: KUBERNETES
      kubernetes:
        role: <service-name>
        service-account-token-file: /var/run/secrets/kubernetes.io/serviceaccount/token
```

### SSL/TLS

All services use SSL/TLS with:
- Self-signed certificates (or bring your own)
- PKCS12 keystores
- JKS truststores

### OAuth2/JWT

Services are protected with OAuth2 resource server configuration:

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://your-oauth-server/auth/realms/your-realm
```

## 📊 Monitoring

### Health Endpoints

Each service exposes:
- `/actuator/health` - Overall health status
- `/actuator/health/liveness` - Liveness probe
- `/actuator/health/readiness` - Readiness probe
- `/actuator/metrics` - Prometheus metrics
- `/actuator/info` - Application info

### Accessing Services

```bash
# Get routes
oc get routes -n microservices-demo

# Test with JWT token
TOKEN="your-jwt-token"
curl -k -H "Authorization: Bearer $TOKEN" \
  https://rabbitmq-service-route-microservices-demo.apps.cluster.com/actuator/health
```

## 🐛 Troubleshooting

### Common Issues

1. **Vault Connection Failed**
   ```bash
   oc exec -it vault-0 -- vault status
   oc logs deployment/rabbitmq-service
   ```

2. **SSL Certificate Issues**
   ```bash
   oc get secret ssl-keystore -o yaml
   oc exec -it <pod-name> -- ls -la /etc/ssl/certs/
   ```

3. **Message Broker Connection**
   ```bash
   oc get pods | grep -E "rabbitmq|kafka|solace"
   oc logs statefulset/rabbitmq
   ```

4. **Service Account Issues**
   ```bash
   oc get sa
   oc describe sa rabbitmq-service-sa
   ```

## 📚 Documentation

For detailed step-by-step instructions, see:
- [DEPLOYMENT-GUIDE.md](DEPLOYMENT-GUIDE.md) - Complete deployment guide
- Individual service code files for implementation examples

## 🧪 Testing

### Send Test Messages

**RabbitMQ Service**:
```bash
curl -k -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '"Hello from RabbitMQ"' \
  https://rabbitmq-service-route.../api/messages
```

**Kafka Service**:
```bash
curl -k -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '"Hello from Kafka"' \
  https://kafka-service-route.../api/messages
```

**Solace Service**:
```bash
curl -k -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '"Hello from Solace"' \
  https://solace-service-route.../api/messages
```

## 🔄 Scaling

### Manual Scaling
```bash
oc scale deployment rabbitmq-service --replicas=3 -n microservices-demo
```

### Auto-scaling
HPA is configured for each service based on CPU and memory utilization (70% and 80% respectively).

## 🧹 Cleanup

```bash
# Delete entire project
oc delete project microservices-demo

# Or delete individual resources
oc delete deployment rabbitmq-service kafka-service solace-service
oc delete statefulset rabbitmq kafka solace vault
oc delete svc --all
oc delete route --all
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly
5. Submit a pull request

## 📝 License

This project is provided as-is for educational and demonstration purposes.

## 🆘 Support

For issues and questions:
1. Check the [DEPLOYMENT-GUIDE.md](DEPLOYMENT-GUIDE.md)
2. Review OpenShift logs: `oc logs <pod-name>`
3. Check pod events: `oc describe pod <pod-name>`
4. Review service events: `oc get events --sort-by='.lastTimestamp'`

## 🎯 Next Steps

After successful deployment:
1. Implement CI/CD pipeline (Jenkins, Tekton, ArgoCD)
2. Add distributed tracing (Jaeger)
3. Implement API Gateway
4. Add service mesh (Istio)
5. Set up centralized logging (EFK/ELK)
6. Configure backup and disaster recovery

---

**Happy Deploying! 🚀**
