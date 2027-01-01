package com.formation.eda.inventory;

import com.formation.eda.kafka.security.ApiSecurityConfiguration;
import com.formation.eda.kafka.health.KafkaHealthConfiguration;
import com.formation.eda.kafka.outbox.OutboxConfiguration;
import com.formation.eda.kafka.reliability.ConsumerReliabilityConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Reserve ou refuse le stock. Participant de la saga.
 *
 * <p>WHY les deux configurations sont importees explicitement : {@code common-kafka} ne declare
 * aucune auto-configuration, volontairement — un service prend ce dont il a besoin, et cela se lit
 * ici.
 *
 * <p><b>WHY {@code @EnableScheduling}</b> : sans lui, le polling de l'outbox serait inerte et muet.
 * Le stock serait deduit en base, la ligne d'outbox ecrite, et aucun {@code StockReserved}
 * n'atteindrait jamais le topic : la commande resterait en attente de stock pour toujours, alors
 * que la marchandise serait bel et bien reservee. C'est la panne de P5-T6, aggravee par le fait
 * qu'ici elle immobilise des articles.
 */
@SpringBootApplication
@EnableScheduling
@Import({ConsumerReliabilityConfiguration.class, OutboxConfiguration.class,
        KafkaHealthConfiguration.class, ApiSecurityConfiguration.class})
public class InventoryServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
