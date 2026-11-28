package com.formation.eda.order;

import com.formation.eda.kafka.outbox.EventPublisher;
import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Vérifie que le contexte démarre, <b>et</b> que ce dont la phase 5 dépend est bien là.
 *
 * <p>Ni broker ni base requis : le producteur Kafka se connecte paresseusement, Hikari n'ouvre
 * une connexion qu'à la première requête, et Flyway est désactivé — c'est le seul composant qui
 * exigerait une base <b>au démarrage</b>. Le schéma lui-même est vérifié contre un vrai Postgres
 * par {@code OutboxSchemaIT}, sous le profil {@code integration}.
 */
@SpringBootTest(properties = "spring.flyway.enabled=false")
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
}
