package com.formation.eda.order;

import com.formation.eda.events.Topics;
import com.formation.eda.kafka.outbox.EventPublisher;
import com.formation.eda.kafka.reliability.IdempotentRecordInterceptor;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.order.api.OrderQueryController;
import com.formation.eda.order.api.ProjectionAdminController;
import com.formation.eda.order.application.AdvanceOrderService;
import com.formation.eda.order.application.OrderEventAppender;
import com.formation.eda.order.application.ProjectionRebuildService;
import com.formation.eda.order.application.EventSourcedOrders;
import com.formation.eda.order.application.OrderProjector;
import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import com.formation.eda.order.application.SagaTimeoutService;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Vérifie que le contexte démarre, <b>et</b> que ce dont la phase 5 dépend est bien là.
 *
 * <p>Ni broker ni base requis : le producteur Kafka se connecte paresseusement, Hikari n'ouvre
 * une connexion qu'à la première requête, et Flyway est désactivé — c'est le seul composant qui
 * exigerait une base <b>au démarrage</b>. Le schéma lui-même est vérifié contre un vrai Postgres
 * par {@code OutboxSchemaIT}, sous le profil {@code integration}.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        // P6-T5 : ce service a DES listeners, desormais. Sans cette ligne, le contexte de test
        // ouvrirait neuf conteneurs sur le vrai broker, rejouerait l'historique des trois topics
        // et ecrirait dans la base de developpement. Les conteneurs restent ENREGISTRES, donc
        // l'assertion sur les neuf topics tient : seul leur demarrage est supprime.
        "spring.kafka.listener.auto-startup=false",
        // P6-T7, meme piege que l'outbox plus bas, en pire : sans cette ligne ce test
        // ANNULERAIT les commandes en attente de la base de developpement, et publierait leurs
        // OrderCancelled dans le vrai broker. Une annulation ne se defait pas.
        "eda.saga.initial-delay=1h",
        // Un fixedDelay part IMMEDIATEMENT au demarrage du contexte. Sans cette ligne, ce test
        // publie les lignes en attente de la base de developpement vers le vrai broker — ce
        // qu'il a fait le 2026-12-19, en publiant une ligne qu'aucun test n'avait ecrite. La
        // tache reste enregistree, donc l'assertion ci-dessous tient : seule son execution est
        // repoussee au-dela de la vie du contexte.
        "eda.outbox.initial-delay=1h"})
class OrderServiceApplicationTest {

    @Autowired
    private PlaceOrderService placeOrderService;

    @Autowired
    private EventPublisher eventPublisher;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private Map<String, DataSource> dataSources;

    @Autowired
    private AdvanceOrderService advanceOrderService;

    @Autowired
    private OrderSagaStore orderSagaStore;

    @Autowired
    private ProcessedEventStore processedEventStore;

    @Autowired
    private IdempotentRecordInterceptor idempotentRecordInterceptor;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    // WHY ApplicationContext et non Map<String, ScheduledTaskHolder> : une Map injectee est une
    // dependance REQUISE. Sans @EnableScheduling, aucun bean de ce type n'existe, le contexte
    // refuse de demarrer et les QUATRE tests de cette classe tombent sur la meme erreur — le
    // diagnostic disparait sous le bruit. Ici, seul le test concerne echoue, avec son message.
    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("le contexte demarre avec la persistance et la publication cablees")
    void contextLoadsWithPersistenceAndPublicationWiredIn() {
        assertThat(placeOrderService).isNotNull();
        assertThat(orders).isNotNull();
        // Vient de common-kafka par @Import, pas d'un scan de composants : un @Component y
        // serait invisible depuis com.formation.eda.order (constate en deplacant la classe).
        assertThat(eventPublisher).isNotNull();
    }

    @Test
    @DisplayName("les deux cotes de la phase 8 sont cables, et le cote lecture est SEUL sur le GET")
    void bothSidesOfPhaseEightAreWiredIn() {
        // L'event store et le repli (P8-T1 a P8-T3), la projection et son projecteur (P8-T4), et
        // le controleur de lecture (P8-T5). Une configuration ne se compile pas : sans cette
        // assertion, retirer un @Bean ne casserait rien avant le premier appel.
        assertThat(context.getBean(OrderEventStore.class)).isNotNull();
        assertThat(context.getBean(EventSourcedOrders.class)).isNotNull();
        assertThat(context.getBean(OrderSummaryStore.class)).isNotNull();
        assertThat(context.getBean(OrderProjector.class)).isNotNull();
        assertThat(context.getBean(OrderQueryController.class)).isNotNull();
        assertThat(context.getBean(ProjectionRebuildService.class)).isNotNull();
        assertThat(context.getBean(ProjectionAdminController.class)).isNotNull();
        // Le point unique par lequel l'histoire se remplit. Une configuration ne se compile pas :
        // sans cette assertion, retirer son @Bean laisserait le contexte demarrer, et l'event
        // store se vider de tout evenement a venir sans qu'un seul test ne change de couleur.
        assertThat(context.getBean(OrderEventAppender.class)).isNotNull();
    }

    @Test
    @DisplayName("le gestionnaire de transactions est celui de JPA, et il n'y a qu'une DataSource")
    void theTransactionManagerIsJpaAndThereIsASingleDataSource() {
        // C'est l'hypothese dont depend TOUTE la phase 5. JpaTransactionManager lie la
        // connexion JDBC sous la cle de la DataSource, et c'est pour cette raison que le
        // JdbcClient de l'outbox rejoint la transaction d'Hibernate. Avec un
        // JdbcTransactionManager seul — ce que donne starter-jdbc sans JPA — Hibernate ne
        // rejoindrait pas, l'etat et l'evenement seraient dans DEUX transactions, et l'outbox
        // ne garantirait plus rien.
        assertThat(transactionManager.getClass().getName())
                .isEqualTo("org.springframework.orm.jpa.JpaTransactionManager");
        assertThat(dataSources).hasSize(1);
    }

    @Test
    @DisplayName("l'auto-configuration Flyway de Boot est au classpath")
    void bootFlywayAutoConfigurationIsOnTheClasspath() {
        // PIEGE Spring Boot 4, trouve en P4-T6 : « org.flywaydb:flyway-core » apporte la
        // bibliotheque, PAS l'auto-configuration. Avec flyway-core seul, le contexte demarre
        // sans rien dire et aucune migration n'est appliquee.
        assertThat(ClassUtils.isPresent(
                "org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration",
                getClass().getClassLoader()))
                .as("spring-boot-starter-flyway doit etre declare, pas seulement flyway-core")
                .isTrue();
    }

    @Test
    @DisplayName("le polling et la purge de l'outbox sont reellement ordonnances")
    void theOutboxPollingAndPurgeAreActuallyScheduled() {
        // PIEGE constate le 2026-12-19, en verifiant P5-T6 sur l'infra reelle : OutboxConfiguration
        // porte deux @Scheduled (le polling de P5-T4 et la purge de P5-T5), mais une annotation
        // @Scheduled est INERTE sans @EnableScheduling, et sans le moindre avertissement. Le
        // service demarrait, POST /orders repondait 202, la ligne d'outbox etait ecrite — et
        // personne ne la publiait JAMAIS. Les tests d'integration de la phase appellent
        // publishPending() directement : aucun d'eux ne pouvait voir que rien ne l'appelait.
        //
        // WHY cette assertion et non un chronometre : attendre qu'une publication arrive
        // exigerait un broker et rendrait le test lent et intermittent. Ce qui manque n'est pas
        // la publication, c'est l'ORDONNANCEUR — et son absence est verifiable sans horloge.
        Map<String, ScheduledTaskHolder> scheduledTaskHolders =
                context.getBeansOfType(ScheduledTaskHolder.class);

        assertThat(scheduledTaskHolders)
                .as("@EnableScheduling manquant : aucun ScheduledTaskHolder dans le contexte, "
                        + "donc aucun @Scheduled n'est execute")
                .isNotEmpty();

        Set<String> scheduled = scheduledTaskHolders.values().stream()
                .flatMap(holder -> holder.getScheduledTasks().stream())
                .map(ScheduledTask::toString)
                .collect(java.util.stream.Collectors.toSet());

        assertThat(scheduled)
                .as("les deux taches de l'outbox doivent etre enregistrees : %s", scheduled)
                .anyMatch(task -> task.contains("OutboxPollingTrigger.poll"))
                .anyMatch(task -> task.contains("OutboxPurgeTrigger.purge"));
    }

    // --- P6-T7 : le seul changement d'etat qu'aucun evenement ne declenche -------------------

    @Test
    @DisplayName("le balayage des commandes expirees est bien ordonnance")
    void thetimeoutSweepIsScheduled() {
        // MEME defaut que celui de l'outbox, et encore plus discret : une commande abandonnee
        // reste simplement en attente, et personne ne vient se plaindre qu'un evenement n'a PAS
        // ete publie. SagaTimeoutServiceTest appelle sweep() directement : aucun test d'unite ne
        // peut voir que rien ne l'appelle.
        Set<String> scheduled = context.getBeansOfType(ScheduledTaskHolder.class).values().stream()
                .flatMap(holder -> holder.getScheduledTasks().stream())
                .map(ScheduledTask::toString)
                .collect(java.util.stream.Collectors.toSet());

        assertThat(scheduled)
                .as("le balayage des commandes expirees doit etre enregistre : %s", scheduled)
                .anyMatch(task -> task.contains("SagaTimeoutTrigger.sweep"));

        assertThat(context.getBean(SagaTimeoutService.class)).isNotNull();
        // Son propre ordonnanceur : le poser sur celui de l'outbox, qui n'a qu'UN thread, ferait
        // attendre la publication derriere la transaction du balayage — qui ECRIT dans l'outbox.
        assertThat(context.containsBean("sagaScheduler")).isTrue();
    }

    // --- P6-T5 : ce service consomme, maintenant -------------------------------------------

    @Test
    @DisplayName("la machine a etats de la saga et son registre sont cables")
    void theSagaStateMachineIsWiredIn() {
        assertThat(advanceOrderService).isNotNull();
        assertThat(orderSagaStore).isNotNull();
        // Viennent de ConsumerReliabilityConfiguration, importee en P6-T5 : sans elle, les
        // listeners tourneraient sans idempotence, sans etages de retry et sans DLT.
        assertThat(processedEventStore).isNotNull();
        assertThat(idempotentRecordInterceptor).isNotNull();
    }

    @Test
    @DisplayName("les neuf listeners sont enregistres : trois topics, trois etages chacun")
    void theNineListenersAreRegistered() {
        // WHY verifier les neuf : un etage de retry sans listener est un topic ou les echecs
        // s'accumulent sans que personne ne les relise, et c'est muet. Ce service est celui qui en
        // a le plus besoin — il consomme trois topics alimentes par trois services, et c'est par
        // ces etages que passe le desordre entre eux.
        Set<String> topics = listenerRegistry.getListenerContainers().stream()
                .flatMap(container -> Arrays.stream(container.getContainerProperties().getTopics()))
                .collect(java.util.stream.Collectors.toSet());

        assertThat(topics).containsExactlyInAnyOrder(
                Topics.PAYMENT_EVENTS,
                Topics.PAYMENT_EVENTS_RETRY_1,
                Topics.PAYMENT_EVENTS_RETRY_2,
                Topics.INVENTORY_EVENTS,
                Topics.INVENTORY_EVENTS_RETRY_1,
                Topics.INVENTORY_EVENTS_RETRY_2,
                Topics.SHIPPING_EVENTS,
                Topics.SHIPPING_EVENTS_RETRY_1,
                Topics.SHIPPING_EVENTS_RETRY_2);
        // Et surtout PAS son propre topic : ce service n'a rien a apprendre de ses propres faits,
        // il les a ecrits. C'est la phase 8 qui l'y abonnera, pour reconstruire l'agregat.
        assertThat(topics).doesNotContain(Topics.ORDER_EVENTS);
    }

    @Test
    @DisplayName("le deserialiseur configure est celui qui aiguille sur le type")
    void theConfiguredDeserializerRoutesOnTheEventType() {
        // Ce service lit trois topics portant CINQ types. Avec json.value.type, quatre d'entre eux
        // arriveraient au constructeur compact du mauvais record et partiraient en DLT en se
        // faisant passer pour une panne. La configuration est la seule chose qui l'empeche, et une
        // configuration ne se compile pas.
        String delegate = context.getEnvironment().getProperty(
                "spring.kafka.consumer.properties.spring.deserializer.value.delegate.class");

        assertThat(delegate)
                .isEqualTo("com.formation.eda.kafka.json.EventTypeRoutingDeserializer");
        assertThat(ClassUtils.isPresent(delegate, getClass().getClassLoader())).isTrue();
    }
}
