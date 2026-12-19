package com.formation.eda.shipping;

import com.formation.eda.events.Topics;
import com.formation.eda.shipping.application.CreateShipmentService;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.IdempotentRecordInterceptor;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifie que le contexte demarre, <b>et</b> que ce dont l'expedition depend est bien la.
 *
 * <p>Ni broker ni base requis : les conteneurs de listeners ne demarrent pas, le producteur Kafka
 * se connecte paresseusement, Hikari n'ouvre une connexion qu'a la premiere requete, et Flyway est
 * desactive — c'est le seul composant qui exigerait une base <b>au demarrage</b>.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        "spring.kafka.listener.auto-startup=false",
        // Un fixedDelay part IMMEDIATEMENT au demarrage du contexte (CLAUDE.md §5) : sans cette
        // ligne, ce test publierait vers le vrai broker les lignes en attente de la base de
        // developpement.
        "eda.outbox.initial-delay=1h"})
class ShippingServiceApplicationTest {

    @Autowired
    private CreateShipmentService createShipmentService;

    @Autowired
    private ShipmentRegistry shipmentRegistry;

    @Autowired
    private ReservationLedger reservationLedger;

    @Autowired
    private OrderScopeProjection orderScopeProjection;

    @Autowired
    private OutboxWriter outboxWriter;

    @Autowired
    private IdempotentRecordInterceptor idempotentRecordInterceptor;

    @Autowired
    private ProcessedEventStore processedEventStore;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Autowired
    private Map<String, DataSource> dataSources;

    // WHY ApplicationContext et non Map<String, ScheduledTaskHolder> : une Map injectee est une
    // dependance REQUISE. Sans @EnableScheduling, aucun bean de ce type n'existe, le contexte
    // refuse de demarrer, et TOUS les tests tombent sur la meme erreur.
    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le contexte demarre avec le registre, les projections et l'outbox cables")
    void contextLoadsWithTheShipmentWiredIn() {
        assertThat(createShipmentService).isNotNull();
        assertThat(shipmentRegistry).isNotNull();
        assertThat(reservationLedger).isNotNull();
        assertThat(orderScopeProjection).isNotNull();
        assertThat(outboxWriter).isNotNull();
        assertThat(idempotentRecordInterceptor).isNotNull();
        assertThat(processedEventStore).isNotNull();
        assertThat(dataSources).hasSize(1);
    }

    @Test
    @DisplayName("les six listeners sont enregistres : deux topics, trois etages chacun")
    void theSixListenersAreRegistered() {
        // WHY verifier les six : ce service est le premier a consommer DEUX topics metier, et un
        // etage de retry sans listener est un topic ou les echecs s'accumulent sans que personne ne
        // les relise. C'est par ces etages que passe le desordre entre topics — sans eux, un
        // PaymentAuthorized arrive avant son OrderPlaced finirait en DLT au premier essai.
        Set<String> topics = listenerRegistry.getListenerContainers().stream()
                .flatMap(container -> Arrays.stream(container.getContainerProperties().getTopics()))
                .collect(Collectors.toSet());

        assertThat(topics).containsExactlyInAnyOrder(
                Topics.ORDER_EVENTS,
                Topics.ORDER_EVENTS_RETRY_1,
                Topics.ORDER_EVENTS_RETRY_2,
                Topics.INVENTORY_EVENTS,
                Topics.INVENTORY_EVENTS_RETRY_1,
                Topics.INVENTORY_EVENTS_RETRY_2);
    }

    @Test
    @DisplayName("le deserialiseur configure est celui qui aiguille sur le type")
    void theConfiguredDeserializerRoutesOnTheEventType() {
        // WHY ce test : ce service lit un topic qui porte DEUX types. Avec json.value.type, le
        // mauvais type arriverait au constructeur compact du record et partirait en DLT en se
        // faisant passer pour une panne. La configuration est la seule chose qui l'empeche, et une
        // configuration ne se compile pas.
        String delegate = context.getEnvironment().getProperty(
                "spring.kafka.consumer.properties.spring.deserializer.value.delegate.class");

        assertThat(delegate)
                .as("le delegue doit etre EventTypeRoutingDeserializer, pas celui de Confluent")
                .isEqualTo("com.formation.eda.kafka.json.EventTypeRoutingDeserializer");
        assertThat(ClassUtils.isPresent(delegate, getClass().getClassLoader())).isTrue();
    }

    @Test
    @DisplayName("l'auto-configuration Flyway de Boot est au classpath")
    void bootFlywayAutoConfigurationIsOnTheClasspath() {
        // PIEGE Spring Boot 4 : flyway-core apporte la bibliotheque, PAS l'auto-configuration.
        // Avec flyway-core seul, le contexte demarre sans un mot et aucune migration n'est
        // appliquee — ici, le registre des expeditions n'existerait meme pas.
        assertThat(ClassUtils.isPresent(
                "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration",
                getClass().getClassLoader()))
                .as("spring-boot-starter-flyway doit etre declare, pas seulement flyway-core")
                .isTrue();
    }

    @Test
    @DisplayName("le polling de l'outbox est reellement ordonnance")
    void theOutboxPollingIsActuallyScheduled() {
        // PIEGE qui a coute quatre taches a order-service : un @Scheduled est INERTE sans
        // @EnableScheduling. Ici, le colis serait enregistre en base et aucun ShipmentCreated
        // n'atteindrait le topic : un colis que plus aucune commande n'attend.
        Map<String, ScheduledTaskHolder> holders = context.getBeansOfType(ScheduledTaskHolder.class);

        assertThat(holders)
                .as("@EnableScheduling manquant : aucun ScheduledTaskHolder dans le contexte")
                .isNotEmpty();

        Set<String> scheduled = holders.values().stream()
                .flatMap(holder -> holder.getScheduledTasks().stream())
                .map(ScheduledTask::toString)
                .collect(Collectors.toSet());

        assertThat(scheduled)
                .as("les taches de l'outbox doivent etre enregistrees : %s", scheduled)
                .anyMatch(task -> task.contains("OutboxPollingTrigger.poll"))
                .anyMatch(task -> task.contains("OutboxPurgeTrigger.purge"));
    }
}
