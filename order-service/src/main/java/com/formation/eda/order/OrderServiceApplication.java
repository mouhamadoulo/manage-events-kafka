package com.formation.eda.order;

import org.springframework.boot.SpringApplication;
import com.formation.eda.kafka.outbox.PublicationConfiguration;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

/**
 * Agregat Order : event sourcing, CQRS, outbox. Demarre la saga.
 */
@SpringBootApplication
@Import(PublicationConfiguration.class)
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
