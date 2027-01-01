package com.formation.eda.shipping;

import com.formation.eda.kafka.security.ApiSecurityConfiguration;
import com.formation.eda.kafka.health.KafkaHealthConfiguration;
import com.formation.eda.kafka.outbox.OutboxConfiguration;
import com.formation.eda.kafka.reliability.ConsumerReliabilityConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Cree l'expedition d'une commande entierement reservee. Participant de la saga.
 *
 * <p><b>WHY {@code @EnableScheduling}</b> : sans lui, le polling de l'outbox serait inerte et muet.
 * Le colis serait enregistre en base et aucun {@code ShipmentCreated} n'atteindrait le topic : la
 * commande resterait eternellement en attente d'expedition alors que le colis existe.
 */
@SpringBootApplication
@EnableScheduling
@Import({ConsumerReliabilityConfiguration.class, OutboxConfiguration.class,
        KafkaHealthConfiguration.class, ApiSecurityConfiguration.class})
public class ShippingServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(ShippingServiceApplication.class, args);
    }
}
