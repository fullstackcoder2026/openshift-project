// RabbitMQServiceApplication.java
package com.example.rabbitmq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class RabbitMQServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(RabbitMQServiceApplication.class, args);
    }
}

// RabbitMQConfig.java
package com.example.rabbitmq.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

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
        return QueueBuilder.durable(queueName)
                .withArgument("x-message-ttl", 86400000) // 24 hours
                .build();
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

// SecurityConfig.java
package com.example.rabbitmq.config;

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

// MessageProducer.java
package com.example.rabbitmq.service;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageProducer {
    
    private final RabbitTemplate rabbitTemplate;
    
    @Value("${rabbitmq.exchange.name:demo-exchange}")
    private String exchangeName;
    
    @Value("${rabbitmq.routing.key:demo-routing-key}")
    private String routingKey;
    
    public void sendMessage(String message) {
        log.info("Sending message: {}", message);
        rabbitTemplate.convertAndSend(exchangeName, routingKey, message);
        log.info("Message sent successfully");
    }
}

// MessageConsumer.java
package com.example.rabbitmq.service;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class MessageConsumer {
    
    @RabbitListener(queues = "${rabbitmq.queue.name:demo-queue}")
    public void consumeMessage(String message) {
        log.info("Received message: {}", message);
        // Process the message
        processMessage(message);
    }
    
    private void processMessage(String message) {
        // Business logic here
        log.info("Processing message: {}", message);
    }
}

// MessageController.java
package com.example.rabbitmq.controller;

import com.example.rabbitmq.service.MessageProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController {
    
    private final MessageProducer messageProducer;
    
    @PostMapping
    public ResponseEntity<String> sendMessage(@RequestBody String message) {
        messageProducer.sendMessage(message);
        return ResponseEntity.ok("Message sent successfully");
    }
    
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("RabbitMQ Service is healthy");
    }
}

// VaultConfig.java
package com.example.rabbitmq.config;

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
