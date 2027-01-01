package com.formation.eda.order.application;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.order.infrastructure.persistence.OrderEntity;
import com.formation.eda.order.domain.RequestedLine;
import com.formation.eda.order.infrastructure.persistence.OrderLineEmbeddable;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * <b>La preuve que l'état et l'événement partagent une seule transaction.</b>
 *
 * <p>Ce test est, avec {@code DualWriteLossIT}, la démonstration pédagogique de la phase. Et il
 * peut être vert sans rien prouver, pour une raison précise : <b>JPA écrit en différé</b>.
 * L'{@code INSERT} de l'outbox part tout de suite (c'est du {@code JdbcClient}), celui de
 * {@code orders} n'est flushé qu'au commit. Un test qui se contenterait de provoquer une
 * exception et de constater deux tables vides ne saurait pas distinguer « le rollback a
 * fonctionné » de « l'{@code INSERT orders} n'avait jamais atteint la base ».
 *
 * <p>D'où le {@code flush()} explicite : il force l'{@code INSERT} à partir <b>avant</b>
 * l'échec, de sorte que les deux écritures soient réellement dans la base au moment où le
 * rollback les annule. C'est la seule version de ce test qui prouve quelque chose.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:59092",
        "spring.kafka.properties.schema.registry.url=mock://single-transaction"
})
class SingleTransactionIT {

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
    private PlaceOrderService placeOrderService;

    @Autowired
    private OrderRepository orders;

    @Autowired
    private TransactionTemplate transactions;

    @Autowired
    private EntityManager entityManager;

    /**
     * Le {@link JdbcClient} de l'APPLICATION, celui qui partage la {@code DataSource} — donc la
     * transaction — avec Hibernate.
     *
     * <p>Premiere version de ce test : l'insert de l'outbox passait par une {@code DataSource}
     * creee a la main, donc par une AUTRE connexion. Il etait commite independamment et
     * survivait au rollback — {@code expected: 0L but was: 1L}. Le test a donc detecte sur
     * lui-meme l'exact defaut qu'il existe pour detecter : deux ecritures qui croient partager
     * une transaction sans la partager.
     */
    @Autowired
    private JdbcClient applicationJdbc;

    @BeforeEach
    void clean() {
        // Les tables de l'event sourcing sont effacees NOMMEMENT plutot que par cascade : la liste
        // des tables videes doit rester lisible dans le test, et une cle etrangere ajoutee plus
        // tard doit faire echouer ce truncate plutot que d'emporter des lignes en silence.
        jdbc().sql("truncate table order_reservation, order_line, orders").update();
        jdbc().sql("truncate table order_events, order_summary, order_snapshot").update();
        jdbc().sql("truncate table outbox").update();
        jdbc().sql("truncate table outbox_progress").update();
    }

    @Test
    @DisplayName("la commande et son evenement sont committes ensemble")
    void theOrderAndItsEventAreCommittedTogether() {
        placeOrderService.placeOrder("customer-1", lines(), "EUR", OrderChannel.WEB);

        // Depuis une autre connexion : les deux ecritures ont bien ete commitees.
        assertThat(countFromAnotherConnection("orders")).isEqualTo(1);
        assertThat(countFromAnotherConnection("outbox")).isEqualTo(1);
    }

    @Test
    @DisplayName("l'histoire et la projection sont commitees avec l'etat et l'outbox")
    void thehistoryAndTheProjectionAreCommittedWithTheRest() {
        String orderId = placeOrderService
                .placeOrder("customer-1", lines(), "EUR", OrderChannel.WEB).orderId();

        // QUATRE ecritures, une seule transaction. Lues depuis une AUTRE connexion, donc apres
        // commit : c'est la seule lecture qui prouve quelque chose ici.
        assertThat(countFromAnotherConnection("orders")).isEqualTo(1);
        assertThat(countFromAnotherConnection("outbox")).isEqualTo(1);
        assertThat(countFromAnotherConnection("order_events")).isEqualTo(1);
        assertThat(countFromAnotherConnection("order_summary")).isEqualTo(1);

        // L'histoire commence bien a 1, et porte le type attendu.
        assertThat(jdbcFromAnotherConnection()
                .sql("select sequence, event_type from order_events where aggregate_id = ?")
                .param(orderId)
                .query((rs, n) -> rs.getLong("sequence") + ":" + rs.getString("event_type"))
                .list())
                .containsExactly("1:OrderPlaced");

        // Et la projection est deja lisible, a la version 1, avec son echelle monetaire intacte.
        assertThat(jdbcFromAnotherConnection()
                .sql("select status, version, total_amount from order_summary where order_id = ?")
                .param(orderId)
                .query((rs, n) -> rs.getString("status") + ":" + rs.getLong("version")
                        + ":" + rs.getBigDecimal("total_amount").toPlainString())
                .single())
                .isEqualTo("PENDING_PAYMENT:1:9.90");
    }

    @Test
    @DisplayName("un echec annule AUSSI l'histoire et la projection")
    void afailureRollsBackTheHistoryAndTheProjectionToo() {
        assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
            placeOrderService.placeOrder("customer-1", lines(), "EUR", OrderChannel.WEB);
            entityManager.flush();
            throw new IllegalStateException("echec apres les quatre ecritures");
        })).isInstanceOf(IllegalStateException.class);

        // Le point du test : l'event store et la projection ne sont pas des ecritures « a cote »
        // qui survivraient au rollback. S'ils passaient par une autre connexion — le defaut que
        // ce fichier existe pour attraper — ils resteraient ici a 1.
        assertThat(countFromAnotherConnection("orders")).isZero();
        assertThat(countFromAnotherConnection("outbox")).isZero();
        assertThat(countFromAnotherConnection("order_events")).isZero();
        assertThat(countFromAnotherConnection("order_summary")).isZero();
    }

    @Test
    @DisplayName("un echec apres l'insert outbox annule aussi l'insert de la commande")
    void aFailureAfterTheOutboxInsertRollsBackTheOrderToo() {
        assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
            orders.save(new OrderEntity("order-rollback", "customer-1", "PENDING_PAYMENT",
                    new BigDecimal("9.90"), "EUR", Instant.now(), "correlation-rollback",
                    List.of(new OrderLineEmbeddable("SKU-1", 1, new BigDecimal("9.90")))));

            // LE point du test : sans ce flush, l'INSERT orders resterait dans le contexte de
            // persistance et n'atteindrait jamais la base. Le test passerait alors sans
            // distinguer un rollback reussi d'une ecriture jamais partie.
            entityManager.flush();

            applicationJdbc.sql("""
                    insert into outbox (aggregate_id, aggregate_sequence, event_type, event_id,
                                        correlation_id, partition_key, topic, payload)
                    values ('order-rollback', 1, 'OrderPlaced', gen_random_uuid(), 'c', 'k',
                            'shop.order.events.v1', '{"a":1}'::jsonb)
                    """).update();

            throw new IllegalStateException("echec apres les deux ecritures");
        })).isInstanceOf(IllegalStateException.class);

        // Les DEUX sont annulees : c'est la meme transaction, donc le meme sort.
        assertThat(countFromAnotherConnection("orders")).isZero();
        assertThat(countFromAnotherConnection("outbox")).isZero();
    }

    @Test
    @DisplayName("la sequence demarre a 1 et s'incremente par agregat")
    void theSequenceStartsAtOneAndIncrementsPerAggregate() {
        String first = placeOrderService.placeOrder("customer-1", lines(), "EUR", OrderChannel.WEB).orderId();
        placeOrderService.placeOrder("customer-1", lines(), "EUR", OrderChannel.WEB);

        // Deux commandes distinctes, donc deux agregats : chacun demarre a 1.
        assertThat(sequencesOf(first)).containsExactly(1L);
        assertThat(countFromAnotherConnection("outbox")).isEqualTo(2);
    }

    private List<Long> sequencesOf(String aggregateId) {
        return jdbcFromAnotherConnection()
                .sql("select aggregate_sequence from outbox where aggregate_id = ? order by aggregate_sequence")
                .param(aggregateId)
                .query(Long.class)
                .list();
    }

    private long countFromAnotherConnection(String table) {
        return jdbcFromAnotherConnection().sql("select count(*) from " + table)
                .query(Long.class).single();
    }

    private JdbcClient jdbc() {
        return jdbcFromAnotherConnection();
    }

    private JdbcClient jdbcFromAnotherConnection() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return JdbcClient.create(dataSource);
    }

    /**
     * WHY {@code SKU-RARE} depuis P12-T8 : le prix ne vient plus d'ici mais du catalogue, et cet
     * article y est tarife <b>9,90</b>. Le choix n'est pas anodin — l'assertion d'echelle
     * monetaire de ce fichier vaut parce que le montant n'est pas rond. Avec {@code SKU-1}, a
     * 10,00, elle passerait en ne prouvant plus rien.
     */
    private static List<RequestedLine> lines() {
        return List.of(new RequestedLine("SKU-RARE", 1));
    }
}
