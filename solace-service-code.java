// SolaceServiceApplication.java
package com.example.solace;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SolaceServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(SolaceServiceApplication.class, args);
    }
}

// SolaceConfig.java
package com.example.solace.config;

import com.solace.spring.boot.autoconfigure.SolaceJmsAutoConfiguration;
import com.solace.spring.cloud.stream.binder.properties.SolaceCommonProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@Import(SolaceJmsAutoConfiguration.class)
public class SolaceConfig {
    
    @Value("${solace.java.host}")
    private String host;
    
    @Value("${solace.java.msgVpn}")
    private String msgVpn;
    
    @Value("${solace.java.clientUsername}")
    private String clientUsername;
    
    @Value("${solace.java.clientPassword}")
    private String clientPassword;
    
    @Bean
    public SolaceCommonProperties solaceCommonProperties() {
        SolaceCommonProperties properties = new SolaceCommonProperties();
        properties.setHost(host);
        properties.setMsgVpn(msgVpn);
        properties.setClientUsername(clientUsername);
        properties.setClientPassword(clientPassword);
        return properties;
    }
}

// SecurityConfig.java
package com.example.solace.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.web.SecurityFilterChain;

import static org.springframework.security.config.Customizer.withDefaults;

@Configuration
@EnableWebSecurity
public class SecurityConfig {
    
    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        http
            .csrf(AbstractHttpConfigurer::disable)
            .authorizeHttpRequests(auth -> auth
                .requestMatchers("/actuator/health/**", "/actuator/info").permitAll()
                .anyRequest().authenticated()
            )
            .oauth2ResourceServer(oauth2 -> oauth2.jwt(withDefaults()));
        return http.build();
    }
}

// SolacePublisher.java
package com.example.solace.service;

import com.solacesystems.jcsmp.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Service
@Slf4j
public class SolacePublisher {
    
    @Value("${solace.java.host}")
    private String host;
    
    @Value("${solace.java.msgVpn}")
    private String msgVpn;
    
    @Value("${solace.java.clientUsername}")
    private String clientUsername;
    
    @Value("${solace.java.clientPassword}")
    private String clientPassword;
    
    @Value("${solace.topic.name:demo/topic}")
    private String topicName;
    
    private JCSMPSession session;
    private XMLMessageProducer producer;
    
    @PostConstruct
    public void init() throws JCSMPException {
        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, host);
        properties.setProperty(JCSMPProperties.VPN_NAME, msgVpn);
        properties.setProperty(JCSMPProperties.USERNAME, clientUsername);
        properties.setProperty(JCSMPProperties.PASSWORD, clientPassword);
        
        session = JCSMPFactory.onlyInstance().createSession(properties);
        session.connect();
        
        producer = session.getMessageProducer(new JCSMPStreamingPublishCorrelatingEventHandler() {
            @Override
            public void handleErrorEx(Object key, JCSMPException cause, long timestamp) {
                log.error("Producer received error for message: {}", key, cause);
            }
            
            @Override
            public void responseReceivedEx(Object key) {
                log.debug("Producer received confirmation for message: {}", key);
            }
        });
        
        log.info("Solace session connected and producer initialized");
    }
    
    public void publishMessage(String message) {
        try {
            Topic topic = JCSMPFactory.onlyInstance().createTopic(topicName);
            TextMessage msg = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
            msg.setText(message);
            
            producer.send(msg, topic);
            log.info("Message published to topic {}: {}", topicName, message);
            
        } catch (JCSMPException e) {
            log.error("Failed to publish message to Solace", e);
            throw new RuntimeException("Failed to publish message", e);
        }
    }
    
    public void publishMessageWithProperties(String message, String correlationId) {
        try {
            Topic topic = JCSMPFactory.onlyInstance().createTopic(topicName);
            TextMessage msg = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
            msg.setText(message);
            msg.setCorrelationId(correlationId);
            msg.setDeliveryMode(DeliveryMode.PERSISTENT);
            msg.setTimeToLive(3600000); // 1 hour
            
            producer.send(msg, topic);
            log.info("Message with correlation ID {} published to topic {}", 
                correlationId, topicName);
            
        } catch (JCSMPException e) {
            log.error("Failed to publish message to Solace", e);
            throw new RuntimeException("Failed to publish message", e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        if (producer != null) {
            producer.close();
        }
        if (session != null) {
            session.closeSession();
        }
        log.info("Solace session closed");
    }
}

// SolaceSubscriber.java
package com.example.solace.service;

import com.solacesystems.jcsmp.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Service
@Slf4j
public class SolaceSubscriber {
    
    @Value("${solace.java.host}")
    private String host;
    
    @Value("${solace.java.msgVpn}")
    private String msgVpn;
    
    @Value("${solace.java.clientUsername}")
    private String clientUsername;
    
    @Value("${solace.java.clientPassword}")
    private String clientPassword;
    
    @Value("${solace.topic.name:demo/topic}")
    private String topicName;
    
    private JCSMPSession session;
    private XMLMessageConsumer consumer;
    
    @PostConstruct
    public void init() throws JCSMPException {
        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, host);
        properties.setProperty(JCSMPProperties.VPN_NAME, msgVpn);
        properties.setProperty(JCSMPProperties.USERNAME, clientUsername);
        properties.setProperty(JCSMPProperties.PASSWORD, clientPassword);
        
        session = JCSMPFactory.onlyInstance().createSession(properties);
        session.connect();
        
        final Topic topic = JCSMPFactory.onlyInstance().createTopic(topicName);
        
        consumer = session.getMessageConsumer(new XMLMessageListener() {
            @Override
            public void onReceive(BytesXMLMessage message) {
                if (message instanceof TextMessage) {
                    TextMessage textMessage = (TextMessage) message;
                    log.info("Received message from topic {}: {}", 
                        topicName, textMessage.getText());
                    
                    // Process the message
                    processMessage(textMessage);
                }
            }
            
            @Override
            public void onException(JCSMPException e) {
                log.error("Consumer received exception", e);
            }
        });
        
        session.addSubscription(topic);
        consumer.start();
        
        log.info("Solace subscriber started for topic: {}", topicName);
    }
    
    private void processMessage(TextMessage message) {
        try {
            String messageText = message.getText();
            String correlationId = message.getCorrelationId();
            
            log.info("Processing message with correlation ID {}: {}", 
                correlationId, messageText);
            
            // Business logic here
            // Simulate processing
            Thread.sleep(100);
            
            // Acknowledge the message
            message.ackMessage();
            
        } catch (Exception e) {
            log.error("Failed to process message", e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        if (consumer != null) {
            consumer.close();
        }
        if (session != null) {
            session.closeSession();
        }
        log.info("Solace subscriber stopped");
    }
}

// MessageController.java
package com.example.solace.controller;

import com.example.solace.service.SolacePublisher;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController {
    
    private final SolacePublisher solacePublisher;
    
    @PostMapping
    public ResponseEntity<String> sendMessage(@RequestBody String message) {
        solacePublisher.publishMessage(message);
        return ResponseEntity.ok("Message published to Solace successfully");
    }
    
    @PostMapping("/with-correlation")
    public ResponseEntity<String> sendMessageWithCorrelation(
        @RequestParam String correlationId,
        @RequestBody String message
    ) {
        solacePublisher.publishMessageWithProperties(message, correlationId);
        return ResponseEntity.ok("Message with correlation ID published to Solace successfully");
    }
    
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Solace Service is healthy");
    }
}

// VaultConfig.java
package com.example.solace.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.vault.authentication.ClientAuthentication;
import org.springframework.vault.authentication.KubernetesAuthentication;
import org.springframework.vault.authentication.KubernetesAuthenticationOptions;
import org.springframework.vault.client.VaultEndpoint;
import org.springframework.vault.config.AbstractVaultConfiguration;
import org.springframework.beans.factory.annotation.Value;

@Configuration
public class VaultConfig extends AbstractVaultConfiguration {
    
    @Value("${spring.cloud.vault.uri}")
    private String vaultUri;
    
    @Value("${spring.cloud.vault.kubernetes.role}")
    private String role;
    
    @Value("${spring.cloud.vault.kubernetes.service-account-token-file}")
    private String serviceAccountTokenFile;
    
    @Override
    public VaultEndpoint vaultEndpoint() {
        return VaultEndpoint.from(java.net.URI.create(vaultUri));
    }
    
    @Override
    public ClientAuthentication clientAuthentication() {
        KubernetesAuthenticationOptions options = KubernetesAuthenticationOptions.builder()
                .role(role)
                .jwtSupplier(() -> {
                    try {
                        return new String(java.nio.file.Files.readAllBytes(
                                java.nio.file.Paths.get(serviceAccountTokenFile)));
                    } catch (Exception e) {
                        throw new RuntimeException("Failed to read service account token", e);
                    }
                })
                .build();
        
        return new KubernetesAuthentication(options, restOperations());
    }
}

// SolaceHealthIndicator.java
package com.example.solace.health;

import com.solacesystems.jcsmp.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component
public class SolaceHealthIndicator implements HealthIndicator {
    
    @Value("${solace.java.host}")
    private String host;
    
    @Value("${solace.java.msgVpn}")
    private String msgVpn;
    
    @Value("${solace.java.clientUsername}")
    private String clientUsername;
    
    @Value("${solace.java.clientPassword}")
    private String clientPassword;
    
    @Override
    public Health health() {
        final JCSMPProperties properties = new JCSMPProperties();
        properties.setProperty(JCSMPProperties.HOST, host);
        properties.setProperty(JCSMPProperties.VPN_NAME, msgVpn);
        properties.setProperty(JCSMPProperties.USERNAME, clientUsername);
        properties.setProperty(JCSMPProperties.PASSWORD, clientPassword);
        
        JCSMPSession session = null;
        try {
            session = JCSMPFactory.onlyInstance().createSession(properties);
            session.connect();
            
            return Health.up()
                .withDetail("solace", "Connected to Solace message broker")
                .withDetail("host", host)
                .withDetail("vpn", msgVpn)
                .build();
                
        } catch (Exception e) {
            return Health.down()
                .withDetail("error", e.getMessage())
                .build();
        } finally {
            if (session != null) {
                session.closeSession();
            }
        }
    }
}
