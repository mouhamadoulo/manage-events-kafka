package com.formation.eda.analytics;

import com.formation.eda.kafka.security.ApiSecurityConfiguration;
import com.formation.eda.kafka.health.KafkaHealthConfiguration;
import org.springframework.context.annotation.Import;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Kafka Streams : agregations fenetrees et detection d'anomalies.
 */
@Import({KafkaHealthConfiguration.class, ApiSecurityConfiguration.class})
@SpringBootApplication
public class AnalyticsServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AnalyticsServiceApplication.class, args);
    }
}
