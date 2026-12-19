package com.formation.eda.order;

import org.springframework.boot.SpringApplication;
import com.formation.eda.kafka.outbox.OutboxConfiguration;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Agregat Order : event sourcing, CQRS, outbox. Demarre la saga.
 *
 * <p><b>WHY {@code @EnableScheduling}</b>, et pourquoi son absence n'a pas ete vue pendant quatre
 * taches : {@code OutboxConfiguration} porte les deux {@code @Scheduled} de la phase — le polling
 * (P5-T4) et la purge (P5-T5) — mais une annotation {@code @Scheduled} est <b>inerte</b> sans
 * celle-ci, et Spring ne dit pas un mot. Le service demarrait, {@code POST /orders} repondait
 * 202, la ligne d'outbox etait ecrite, et <b>personne ne la publiait jamais</b> : l'outbox
 * devenait un dual-write sans sa seconde moitie. Les tests de la phase appellent
 * {@code publishPending()} directement, donc aucun ne pouvait voir que rien ne l'appelait.
 * {@code OrderServiceApplicationTest.theOutboxPollingAndPurgeAreActuallyScheduled} le verifie
 * desormais, comme un autre test verifie la presence de l'auto-configuration Flyway.
 *
 * <p>L'annotation est ici et non dans {@code OutboxConfiguration} : activer l'ordonnancement
 * engage TOUT le service (un {@code @Scheduled} oublie ailleurs se mettrait a tourner), donc
 * c'est une decision de l'application, pas d'un module importe.
 */
@SpringBootApplication
@EnableScheduling
@Import(OutboxConfiguration.class)
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
