package com.formation.eda.order;

import com.formation.eda.kafka.outbox.EventPublisher;
import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.scheduling.config.ScheduledTask;
import org.springframework.scheduling.config.ScheduledTaskHolder;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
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
}
