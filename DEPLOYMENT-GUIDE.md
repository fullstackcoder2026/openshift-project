# OpenShift Microservices Deployment Guide

## Overview
This guide covers deploying 3 Spring Boot microservices on OpenShift/Kubernetes with:
- **Service 1**: RabbitMQ Integration
- **Service 2**: Kafka Integration  
- **Service 3**: Solace Integration

All services integrate with:
- HashiCorp Vault for secrets management
- SSL/TLS encryption
- Kubernetes Service Accounts
- OAuth2/JWT tokens

---

## Prerequisites

### Tools Required
```bash
# OpenShift CLI
oc version

# Kubernetes CLI
kubectl version

# Maven
mvn --version

# Docker/Podman
docker --version

# Vault CLI (optional)
vault version
```

### OpenShift Cluster Access
```bash
# Login to OpenShift cluster
oc login https://api.your-cluster.com:6443 --token=<your-token>

# Create a new project/namespace
oc new-project microservices-demo
```

---

## Phase 1: Infrastructure Setup

### 1.1 Create Service Accounts

```bash
# Create service account for each microservice
oc create serviceaccount rabbitmq-service-sa
oc create serviceaccount kafka-service-sa
oc create serviceaccount solace-service-sa

# Grant permissions (adjust as needed)
oc policy add-role-to-user view system:serviceaccount:microservices-demo:rabbitmq-service-sa
oc policy add-role-to-user view system:serviceaccount:microservices-demo:kafka-service-sa
oc policy add-role-to-user view system:serviceaccount:microservices-demo:solace-service-sa
```

### 1.2 Deploy HashiCorp Vault (If not already available)

**Option A: Using Helm**
```bash
# Add HashiCorp Helm repository
helm repo add hashicorp https://helm.releases.hashicorp.com
helm repo update

# Install Vault
helm install vault hashicorp/vault \
  --set "server.dev.enabled=true" \
  --set "injector.enabled=false" \
  --namespace microservices-demo
```

**Option B: Using OpenShift Template**
```bash
# Deploy Vault in dev mode (for testing)
oc create -f vault-deployment.yaml
```

### 1.3 Configure Vault

```bash
# Port forward to access Vault
oc port-forward vault-0 8200:8200 &

# Initialize Vault (save root token and unseal keys)
export VAULT_ADDR='http://127.0.0.1:8200'
vault operator init

# Unseal Vault (run 3 times with different keys)
vault operator unseal <unseal-key-1>
vault operator unseal <unseal-key-2>
vault operator unseal <unseal-key-3>

# Login with root token
vault login <root-token>

# Enable KV secrets engine
vault secrets enable -path=secret kv-v2

# Store secrets for each service
vault kv put secret/rabbitmq-service \
  spring.rabbitmq.username=admin \
  spring.rabbitmq.password=secret123 \
  spring.rabbitmq.host=rabbitmq-service

vault kv put secret/kafka-service \
  spring.kafka.bootstrap-servers=kafka-service:9092 \
  spring.kafka.properties.sasl.jaas.config='org.apache.kafka.common.security.plain.PlainLoginModule required username="user" password="pass123";'

vault kv put secret/solace-service \
  solace.java.host=solace-service:55555 \
  solace.java.msgVpn=default \
  solace.java.clientUsername=admin \
  solace.java.clientPassword=admin123

# Enable Kubernetes auth
vault auth enable kubernetes

# Configure Kubernetes auth
vault write auth/kubernetes/config \
  kubernetes_host="https://$KUBERNETES_PORT_443_TCP_ADDR:443" \
  kubernetes_ca_cert=@/var/run/secrets/kubernetes.io/serviceaccount/ca.crt \
  token_reviewer_jwt=@/var/run/secrets/kubernetes.io/serviceaccount/token

# Create policies for each service
vault policy write rabbitmq-service-policy - <<EOF
path "secret/data/rabbitmq-service" {
  capabilities = ["read"]
}
EOF

vault policy write kafka-service-policy - <<EOF
path "secret/data/kafka-service" {
  capabilities = ["read"]
}
EOF

vault policy write solace-service-policy - <<EOF
path "secret/data/solace-service" {
  capabilities = ["read"]
}
EOF

# Create Kubernetes auth roles
vault write auth/kubernetes/role/rabbitmq-service \
  bound_service_account_names=rabbitmq-service-sa \
  bound_service_account_namespaces=microservices-demo \
  policies=rabbitmq-service-policy \
  ttl=24h

vault write auth/kubernetes/role/kafka-service \
  bound_service_account_names=kafka-service-sa \
  bound_service_account_namespaces=microservices-demo \
  policies=kafka-service-policy \
  ttl=24h

vault write auth/kubernetes/role/solace-service \
  bound_service_account_names=solace-service-sa \
  bound_service_account_namespaces=microservices-demo \
  policies=solace-service-policy \
  ttl=24h
```

### 1.4 Generate SSL Certificates

```bash
# Create a directory for certificates
mkdir -p ssl-certs && cd ssl-certs

# Generate CA private key
openssl genrsa -out ca-key.pem 4096

# Generate CA certificate
openssl req -new -x509 -days 365 -key ca-key.pem -out ca-cert.pem \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=MyCA"

# Generate server private key
openssl genrsa -out server-key.pem 4096

# Generate server certificate signing request
openssl req -new -key server-key.pem -out server-csr.pem \
  -subj "/C=US/ST=State/L=City/O=Organization/CN=*.microservices-demo.svc.cluster.local"

# Sign server certificate with CA
openssl x509 -req -days 365 -in server-csr.pem -CA ca-cert.pem \
  -CAkey ca-key.pem -CAcreateserial -out server-cert.pem

# Create PKCS12 keystore
openssl pkcs12 -export -in server-cert.pem -inkey server-key.pem \
  -out keystore.p12 -name server -password pass:changeit

# Create truststore
keytool -import -trustcacerts -alias ca -file ca-cert.pem \
  -keystore truststore.jks -storepass changeit -noprompt

# Create Kubernetes secrets for SSL
cd ..
oc create secret generic ssl-keystore \
  --from-file=keystore.p12=ssl-certs/keystore.p12 \
  --from-file=truststore.jks=ssl-certs/truststore.jks

oc create secret generic ssl-passwords \
  --from-literal=keystore-password=changeit \
  --from-literal=truststore-password=changeit
```

### 1.5 Deploy Message Brokers

**RabbitMQ Deployment:**
```bash
oc create -f rabbitmq-deployment.yaml
```

**Kafka Deployment:**
```bash
# Using Strimzi Kafka Operator (recommended)
oc create -f kafka-deployment.yaml
```

**Solace Deployment:**
```bash
oc create -f solace-deployment.yaml
```

---

## Phase 2: Spring Boot Application Development

### 2.1 Service 1: RabbitMQ Service

**pom.xml dependencies:**
```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-amqp</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-starter-vault-config</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-security</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-oauth2-resource-server</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-starter-kubernetes-fabric8-all</artifactId>
    </dependency>
</dependencies>
```

**application.yml:**
```yaml
server:
  port: 8080
  ssl:
    enabled: true
    key-store: file:/etc/ssl/certs/keystore.p12
    key-store-password: ${KEYSTORE_PASSWORD}
    key-store-type: PKCS12
    key-alias: server

spring:
  application:
    name: rabbitmq-service
  cloud:
    vault:
      enabled: true
      uri: http://vault:8200
      authentication: KUBERNETES
      kubernetes:
        role: rabbitmq-service
        kubernetes-path: kubernetes
        service-account-token-file: /var/run/secrets/kubernetes.io/serviceaccount/token
      kv:
        enabled: true
        backend: secret
        application-name: rabbitmq-service
  rabbitmq:
    host: ${spring.rabbitmq.host}
    port: 5672
    username: ${spring.rabbitmq.username}
    password: ${spring.rabbitmq.password}
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://your-oauth-server/auth/realms/your-realm
          jwk-set-uri: https://your-oauth-server/auth/realms/your-realm/protocol/openid-connect/certs

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics
  endpoint:
    health:
      show-details: always
```

**Main Application Class:**
```java
@SpringBootApplication
@EnableScheduling
public class RabbitMQServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(RabbitMQServiceApplication.class, args);
    }
}
```

**RabbitMQ Configuration:**
```java
@Configuration
public class RabbitMQConfig {
    
    @Value("${rabbitmq.queue.name:demo-queue}")
    private String queueName;
    
    @Value("${rabbitmq.exchange.name:demo-exchange}")
    private String exchangeName;
    
    @Value("${rabbitmq.routing.key:demo-routing-key}")
    private String routingKey;
    
    @Bean
    public Queue queue() {
        return new Queue(queueName, true);
    }
    
    @Bean
    public TopicExchange exchange() {
        return new TopicExchange(exchangeName);
    }
    
    @Bean
    public Binding binding(Queue queue, TopicExchange exchange) {
        return BindingBuilder.bind(queue).to(exchange).with(routingKey);
    }
    
    @Bean
    public MessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }
    
    @Bean
    public AmqpTemplate amqpTemplate(ConnectionFactory connectionFactory) {
        RabbitTemplate rabbitTemplate = new RabbitTemplate(connectionFactory);
        rabbitTemplate.setMessageConverter(jsonMessageConverter());
        return rabbitTemplate;
    }
}
```

**Security Configuration:**
```java
@Configuration
@EnableWebSecurity
public class SecurityConfig {
    
    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/actuator/health").permitAll()
                .anyRequest().authenticated()
            )
            .oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()));
        return http.build();
    }
}
```

### 2.2 Service 2: Kafka Service

**pom.xml dependencies:**
```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.kafka</groupId>
        <artifactId>spring-kafka</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-starter-vault-config</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-security</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-oauth2-resource-server</artifactId>
    </dependency>
</dependencies>
```

**application.yml:**
```yaml
server:
  port: 8081
  ssl:
    enabled: true
    key-store: file:/etc/ssl/certs/keystore.p12
    key-store-password: ${KEYSTORE_PASSWORD}
    key-store-type: PKCS12
    key-alias: server

spring:
  application:
    name: kafka-service
  cloud:
    vault:
      enabled: true
      uri: http://vault:8200
      authentication: KUBERNETES
      kubernetes:
        role: kafka-service
        kubernetes-path: kubernetes
        service-account-token-file: /var/run/secrets/kubernetes.io/serviceaccount/token
      kv:
        enabled: true
        backend: secret
        application-name: kafka-service
  kafka:
    bootstrap-servers: ${spring.kafka.bootstrap-servers}
    consumer:
      group-id: kafka-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
    properties:
      security.protocol: SASL_PLAINTEXT
      sasl.mechanism: PLAIN
      sasl.jaas.config: ${spring.kafka.properties.sasl.jaas.config}
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://your-oauth-server/auth/realms/your-realm
          jwk-set-uri: https://your-oauth-server/auth/realms/your-realm/protocol/openid-connect/certs
```

**Kafka Configuration:**
```java
@Configuration
@EnableKafka
public class KafkaConfig {
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(configProps);
    }
    
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

### 2.3 Service 3: Solace Service

**pom.xml dependencies:**
```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>com.solace.spring.boot</groupId>
        <artifactId>solace-spring-boot-starter</artifactId>
        <version>5.1.0</version>
    </dependency>
    <dependency>
        <groupId>org.springframework.cloud</groupId>
        <artifactId>spring-cloud-starter-vault-config</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-security</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-oauth2-resource-server</artifactId>
    </dependency>
</dependencies>
```

**application.yml:**
```yaml
server:
  port: 8082
  ssl:
    enabled: true
    key-store: file:/etc/ssl/certs/keystore.p12
    key-store-password: ${KEYSTORE_PASSWORD}
    key-store-type: PKCS12
    key-alias: server

spring:
  application:
    name: solace-service
  cloud:
    vault:
      enabled: true
      uri: http://vault:8200
      authentication: KUBERNETES
      kubernetes:
        role: solace-service
        kubernetes-path: kubernetes
        service-account-token-file: /var/run/secrets/kubernetes.io/serviceaccount/token
      kv:
        enabled: true
        backend: secret
        application-name: solace-service
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: https://your-oauth-server/auth/realms/your-realm
          jwk-set-uri: https://your-oauth-server/auth/realms/your-realm/protocol/openid-connect/certs

solace:
  java:
    host: ${solace.java.host}
    msgVpn: ${solace.java.msgVpn}
    clientUsername: ${solace.java.clientUsername}
    clientPassword: ${solace.java.clientPassword}
    connectRetries: 3
    reconnectRetries: 3
```

---

## Phase 3: Containerization

### 3.1 Create Dockerfile for Each Service

**Dockerfile (multi-stage build):**
```dockerfile
# Build stage
FROM maven:3.8.6-openjdk-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Runtime stage
FROM openjdk:17-jdk-slim
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar

# Create directory for SSL certificates
RUN mkdir -p /etc/ssl/certs

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

### 3.2 Build and Push Images

```bash
# Build images for each service
docker build -t your-registry/rabbitmq-service:1.0 ./rabbitmq-service
docker build -t your-registry/kafka-service:1.0 ./kafka-service
docker build -t your-registry/solace-service:1.0 ./solace-service

# Push to OpenShift internal registry or external registry
docker push your-registry/rabbitmq-service:1.0
docker push your-registry/kafka-service:1.0
docker push your-registry/solace-service:1.0

# Or use OpenShift builds
oc new-build --binary --name=rabbitmq-service -l app=rabbitmq-service
oc start-build rabbitmq-service --from-dir=./rabbitmq-service --follow
```

---

## Phase 4: Kubernetes Deployment Manifests

### 4.1 RabbitMQ Service Deployment

See `rabbitmq-service-deployment.yaml`

### 4.2 Kafka Service Deployment

See `kafka-service-deployment.yaml`

### 4.3 Solace Service Deployment

See `solace-service-deployment.yaml`

---

## Phase 5: Deployment

### 5.1 Deploy All Services

```bash
# Deploy infrastructure (message brokers, vault)
oc apply -f infrastructure/

# Deploy microservices
oc apply -f rabbitmq-service-deployment.yaml
oc apply -f kafka-service-deployment.yaml
oc apply -f solace-service-deployment.yaml

# Verify deployments
oc get pods
oc get services
oc get routes
```

### 5.2 Create Routes (OpenShift)

```bash
# Create routes for external access
oc create route edge rabbitmq-service-route \
  --service=rabbitmq-service \
  --port=8080

oc create route edge kafka-service-route \
  --service=kafka-service \
  --port=8081

oc create route edge solace-service-route \
  --service=solace-service \
  --port=8082
```

---

## Phase 6: Testing

### 6.1 Verify Vault Integration

```bash
# Check if services can read from Vault
oc exec -it <pod-name> -- cat /vault/secrets/config
```

### 6.2 Test Service Endpoints

```bash
# Get the routes
oc get routes

# Test with OAuth token
TOKEN="your-jwt-token"

# Test RabbitMQ Service
curl -k -H "Authorization: Bearer $TOKEN" \
  https://rabbitmq-service-route-microservices-demo.apps.cluster.com/actuator/health

# Test Kafka Service
curl -k -H "Authorization: Bearer $TOKEN" \
  https://kafka-service-route-microservices-demo.apps.cluster.com/actuator/health

# Test Solace Service
curl -k -H "Authorization: Bearer $TOKEN" \
  https://solace-service-route-microservices-demo.apps.cluster.com/actuator/health
```

### 6.3 Monitor Logs

```bash
# View logs
oc logs -f deployment/rabbitmq-service
oc logs -f deployment/kafka-service
oc logs -f deployment/solace-service

# Check events
oc get events --sort-by='.lastTimestamp'
```

---

## Phase 7: Monitoring and Observability

### 7.1 Deploy Prometheus and Grafana

```bash
# Install Prometheus Operator
oc apply -f https://raw.githubusercontent.com/prometheus-operator/prometheus-operator/main/bundle.yaml

# Create ServiceMonitor for each service
oc apply -f service-monitors/
```

### 7.2 Configure Logging

```bash
# View aggregated logs in OpenShift console
# Or configure EFK/ELK stack for centralized logging
```

---

## Troubleshooting

### Common Issues

1. **Vault Connection Failed**
   ```bash
   # Check Vault status
   oc exec -it vault-0 -- vault status
   
   # Verify service account token
   oc get sa rabbitmq-service-sa -o yaml
   ```

2. **SSL Certificate Issues**
   ```bash
   # Verify secret exists
   oc get secret ssl-keystore
   
   # Check mounted certificates
   oc exec -it <pod-name> -- ls -la /etc/ssl/certs/
   ```

3. **Message Broker Connection Issues**
   ```bash
   # Check if brokers are running
   oc get pods | grep -E "rabbitmq|kafka|solace"
   
   # Test connectivity
   oc exec -it <pod-name> -- nc -zv rabbitmq-service 5672
   ```

4. **OAuth2 Token Validation Failed**
   ```bash
   # Verify JWT issuer is accessible
   curl -k https://your-oauth-server/auth/realms/your-realm/.well-known/openid-configuration
   ```

---

## Security Best Practices

1. **Use Network Policies** to restrict pod-to-pod communication
2. **Enable Pod Security Policies** or Pod Security Standards
3. **Rotate credentials** regularly in Vault
4. **Use separate namespaces** for different environments (dev, staging, prod)
5. **Implement RBAC** for fine-grained access control
6. **Enable audit logging** for compliance
7. **Use image scanning** tools like Clair or Trivy
8. **Implement rate limiting** on API endpoints

---

## Cleanup

```bash
# Delete all resources
oc delete project microservices-demo

# Or delete individual components
oc delete deployment rabbitmq-service kafka-service solace-service
oc delete service rabbitmq-service kafka-service solace-service
oc delete route rabbitmq-service-route kafka-service-route solace-service-route
oc delete secret ssl-keystore ssl-passwords
oc delete sa rabbitmq-service-sa kafka-service-sa solace-service-sa
```

---

## Next Steps

1. Implement CI/CD pipeline using Jenkins/Tekton/ArgoCD
2. Add distributed tracing with Jaeger
3. Implement API Gateway (Kong, Ambassador)
4. Add service mesh (Istio, Linkerd)
5. Implement auto-scaling (HPA, VPA)
6. Set up disaster recovery and backup strategies
7. Implement chaos engineering tests

---

## References

- [Spring Cloud Vault Documentation](https://spring.io/projects/spring-cloud-vault)
- [OpenShift Documentation](https://docs.openshift.com/)
- [Kubernetes Service Accounts](https://kubernetes.io/docs/tasks/configure-pod-container/configure-service-account/)
- [HashiCorp Vault on Kubernetes](https://learn.hashicorp.com/tutorials/vault/kubernetes-sidecar)
