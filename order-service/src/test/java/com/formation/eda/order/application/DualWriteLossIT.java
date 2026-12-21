package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.kafka.outbox.EventPublicationFailedException;
import com.formation.eda.kafka.outbox.EventPublisher;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * <b>La démonstration du dual-write problem.</b> Ce test échoue à prouver quoi que ce soit s'il
 * est écrit négligemment, donc chacun de ses choix compte.
 *
 * <p>Deux ressources transactionnelles — Postgres et Kafka — et pas de transaction commune. En
 * écrivant la base d'abord puis en publiant, un échec de publication laisse une commande
 * durablement en base dont <b>aucun consumer n'entendra jamais parler</b>. Aucune configuration
 * de producteur ne corrige cela : c'est pour ce problème précis que l'outbox existe.
 *
 * <p>WHY un publisher qui lève plutôt qu'un vrai crash de JVM : l'état observable est le même —
 * base écrite, rien publié — et celui-ci est <b>reproductible</b>, ce qu'un {@code System.exit()}
 * au bon moment n'est pas.
 *
 * <p>WHY la vérification passe par une <b>autre connexion</b> : lire depuis la connexion de la
 * transaction montrerait l'état d'une transaction qui n'a peut-être jamais été commitée. C'est
 * exactement la façon dont ce test pourrait être vert sans rien démontrer.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:59092",
        "spring.kafka.properties.schema.registry.url=mock://dual-write-loss"
})
@ActiveProfiles("lab")
class DualWriteLossIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private DualWriteDemoService demo;

    @Autowired
    private FailingPublisher publisher;

    @org.junit.jupiter.api.BeforeEach
    void resetSharedState() {
        // Le double de publisher est un BEAN, donc partage par toutes les methodes de la
        // classe : son etat mutable fuyait d'un test a l'autre et desactivait l'echec attendu
        // par le premier. L'ordre d'execution de JUnit est deterministe mais pas alphabetique,
        // donc le symptome se deplace — exactement le genre de test vert par accident.
        publisher.reset();
        truncateOrders();
    }

    @Test
    @DisplayName("la commande est committee alors que son evenement est perdu")
    void anOrderIsCommittedWhileItsEventIsLost() {
        assertThatThrownBy(() -> demo.placeOrderTheWrongWay("customer-1", lines(), "EUR"))
                .isInstanceOf(EventPublicationFailedException.class);

        // Depuis une AUTRE connexion : la commande a bien survecu a l'echec de publication.
        assertThat(ordersFromAnotherConnection()).isEqualTo(1);
        // Et personne ne le saura jamais.
        assertThat(publisher.published()).isEmpty();
    }

    @Test
    @DisplayName("l'ordre inverse perd la commande au lieu de l'evenement")
    void theOppositeOrderLosesTheOrderInsteadOfTheEvent() {
        // L'autre moitie du probleme, souvent oubliee : publier d'abord ne le resout pas, il
        // deplace la perte. Un consumer reagit alors a un fait qui n'a pas eu lieu.
        publisher.failOnce(false);

        assertThatThrownBy(() -> demo.placeOrderTheWrongWayReversed("customer-2", lines(), "EUR"))
                .isInstanceOf(IllegalStateException.class);

        assertThat(publisher.published()).hasSize(1);
        assertThat(ordersFromAnotherConnection()).isZero();
    }

    private void truncateOrders() {
        jdbcFromAnotherConnection().sql("truncate table order_reservation, order_line, orders").update();
    }

    private long ordersFromAnotherConnection() {
        return jdbcFromAnotherConnection()
                .sql("select count(*) from orders")
                .query(Long.class)
                .single();
    }

    /**
     * WHY une connexion a part : lire depuis celle de la transaction montrerait l'etat d'une
     * transaction qui n'a peut-etre jamais ete commitee. C'est la facon la plus simple de
     * rendre ce test vert sans qu'il prouve quoi que ce soit.
     */
    private JdbcClient jdbcFromAnotherConnection() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return JdbcClient.create(dataSource);
    }

    private static List<OrderLine> lines() {
        return List.of(new OrderLine("SKU-1", 2, new BigDecimal("9.90")));
    }

    /** Publisher qui echoue, pour que la perte soit reproductible. */
    static class FailingPublisher implements EventPublisher {

        private final List<DomainEvent> published = new ArrayList<>();
        private boolean fail = true;

        void failOnce(boolean shouldFail) {
            this.fail = shouldFail;
        }

        void reset() {
            this.fail = true;
            this.published.clear();
        }

        @Override
        public Publication publish(String topic, DomainEvent event) {
            if (fail) {
                throw new EventPublicationFailedException("broker injoignable (simule)", null);
            }
            published.add(event);
            return new Publication(topic, 0, published.size() - 1L);
        }

        List<DomainEvent> published() {
            return published;
        }
    }

    @TestConfiguration
    static class Publishers {

        @Bean
        @Primary
        FailingPublisher failingPublisher() {
            return new FailingPublisher();
        }
    }
}
