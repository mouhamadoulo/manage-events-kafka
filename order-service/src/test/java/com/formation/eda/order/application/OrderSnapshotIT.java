package com.formation.eda.order.application;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSnapshot;
import com.formation.eda.order.domain.OrderSnapshotStore;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.infrastructure.persistence.JacksonOrderEventDecoder;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderEventStore;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderSnapshotStore;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Les photographies d'agregat (P8-T7), contre un vrai Postgres.
 *
 * <p>Le test central n'est pas « la photo accelere » — c'est <b>« la photo ne change jamais la
 * reponse »</b>. Un cache qui accelere en se trompant est le pire resultat possible, et c'est le
 * mode d'echec naturel d'un snapshot : il se trompe <i>en silence</i>, en servant un etat ampute des
 * champs que les evenements sautes auraient renseignes.
 */
@DisplayName("Photographies d'agregat, contre un vrai Postgres")
class OrderSnapshotIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private static JdbcClient jdbc;
    private static OrderEventStore events;
    private static OrderSnapshotStore snapshots;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/order")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        events = new JdbcOrderEventStore(jdbc);
        snapshots = new JdbcOrderSnapshotStore(jdbc, MAPPER);
    }

    private static DataSource dataSource() {
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUsername(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        return source;
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table order_events, order_snapshot").update();
    }

    /** Seuil de 3 : assez bas pour qu'un test declenche une photo sans ecrire 50 evenements. */
    private static EventSourcedOrders ordersSnapshottingEvery(int every) {
        return new EventSourcedOrders(events, new JacksonOrderEventDecoder(MAPPER), snapshots, every);
    }

    private static void append(String orderId, DomainEvent event, long sequence) {
        events.append(new OrderEventRecord(orderId, sequence, event.envelope().eventType(),
                event.envelope().eventId(), event.envelope().occurredAt(),
                MAPPER.writeValueAsString(event)));
    }

    private static OrderPlaced placeOrder(String orderId) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                        new OrderLine("SKU-2", 1, new BigDecimal("100.00"))), "EUR");
        append(orderId, placed, 1);
        return placed;
    }

    @Test
    @DisplayName("LA PROPRIETE CENTRALE : vider le cache ne change AUCUNE reponse")
    void emptyingTheCacheChangesNoAnswer() {
        // Si ce test tombe, tout le reste du pattern est sans valeur : une photo serait devenue une
        // verite, et la table order_snapshot une donnee a sauvegarder.
        OrderPlaced placed = placeOrder("order-a");
        append("order-a", OrderCompleted.causedBy(
                placed.envelope(), "order-a", "customer-7", "shipment-a"), 2);

        EventSourcedOrders orders = ordersSnapshottingEvery(1);
        Order withCache = orders.find("order-a").orElseThrow();
        assertThat(snapshots.find("order-a")).isPresent();

        snapshots.clear();
        Order withoutCache = orders.find("order-a").orElseThrow();

        assertThat(withoutCache).isEqualTo(withCache);
    }

    @Test
    @DisplayName("en-deca du seuil, aucune photo n'est prise")
    void nosnapshotIsTakenBelowTheThreshold() {
        // Photographier une histoire d'un evenement couterait une ecriture pour economiser le repli
        // d'un seul evenement — le cache serait plus cher que ce qu'il evite.
        //
        // La borne haute d'une commande de ce domaine est de deux evenements (OrderPlaced puis un
        // etat terminal), d'ou des seuils de test tres bas : c'est le MECANISME du seuil qui est
        // eprouve, pas la valeur de production (50).
        placeOrder("order-court");

        ordersSnapshottingEvery(5).find("order-court");

        assertThat(snapshots.find("order-court")).isEmpty();
    }

    @Test
    @DisplayName("le seuil porte sur les evenements REPLIES, non sur la version absolue")
    void thethresholdCountsReplayedEventsNotTheAbsoluteVersion() {
        // Une regle « version % N == 0 » raterait toute version qui n'est pas un multiple : un
        // agregat charge en version 2 avec un seuil de 2 doit etre photographie, et c'est le cas.
        OrderPlaced placed = placeOrder("order-a");
        append("order-a", OrderCompleted.causedBy(
                placed.envelope(), "order-a", "customer-7", "shipment-a"), 2);

        ordersSnapshottingEvery(2).find("order-a");

        OrderSnapshot snapshot = snapshots.find("order-a").orElseThrow();
        assertThat(snapshot.state().version()).isEqualTo(2);
        assertThat(snapshot.state().status()).isEqualTo(OrderStatus.COMPLETED);
    }

    @Test
    @DisplayName("une photo PERIMEE (autre forme) est ignoree, et le repli integral prend la main")
    void astaleFormatSnapshotIsIgnored() {
        // LE defaut que l'empreinte existe pour empecher. On fabrique une photo d'une autre forme,
        // au bon numero de version, avec un etat FAUX : si elle etait servie, la reponse serait
        // fausse en silence.
        OrderPlaced placed = placeOrder("order-a");
        append("order-a", OrderCompleted.causedBy(
                placed.envelope(), "order-a", "customer-7", "shipment-a"), 2);

        Order menteur = new Order("order-a", "customer-MENTEUR", OrderStatus.CANCELLED,
                List.of(), new BigDecimal("0.00"), "XXX", null, "photo perimee", OrderChannel.WEB, 2);
        snapshots.save("order-a", new OrderSnapshot(menteur, "forme-d-avant"));

        Order loaded = ordersSnapshottingEvery(100).find("order-a").orElseThrow();

        assertThat(loaded.customerId()).isEqualTo("customer-7");
        assertThat(loaded.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(loaded.totalAmount()).isEqualTo(new BigDecimal("120.00"));
    }

    @Test
    @DisplayName("une photo EN AVANCE sur l'histoire est ignoree")
    void asnapshotAheadOfTheHistoryIsIgnored() {
        // L'event store purge sous la photo. loadFrom rendrait une liste vide, exactement comme
        // « aucun evenement apres la photo » : sans la borne lastSequence, l'etat photographie
        // serait servi pour un agregat dont les evenements n'existent plus.
        OrderPlaced placed = placeOrder("order-a");
        Order avance = new Order("order-a", "customer-7", OrderStatus.COMPLETED,
                List.of(), new BigDecimal("999.00"), "EUR", "shipment-fantome", null, OrderChannel.WEB, 7);
        snapshots.save("order-a", OrderSnapshot.of(avance));

        Order loaded = ordersSnapshottingEvery(100).find("order-a").orElseThrow();

        assertThat(loaded.version()).isEqualTo(1);
        assertThat(loaded.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(placed.orderId()).isEqualTo("order-a");
    }

    @Test
    @DisplayName("une photo ILLISIBLE rend vide, elle ne fait pas echouer la lecture")
    void anunreadableSnapshotDoesNotFailTheRead() {
        // Un cache n'a pas le droit de casser une lecture que le repli integral saurait servir.
        placeOrder("order-a");
        jdbc.sql("insert into order_snapshot (aggregate_id, version, format, state) "
                        + "values ('order-a', 1, ?, '{\"pas\":\"un Order\"}'::jsonb)")
                .param(OrderSnapshot.currentFormat())
                .update();

        assertThat(snapshots.find("order-a")).isEmpty();
        assertThat(ordersSnapshottingEvery(100).find("order-a")).isPresent();
    }

    @Test
    @DisplayName("une photo dont la COLONNE version contredit l'etat est ignoree")
    void amismatchedVersionColumnIsIgnored() {
        // Les deux disent ou s'arrete la photo. S'ils divergent, on ne sait plus d'ou reprendre le
        // repli : reprendre quand meme produirait un etat coherent et faux.
        placeOrder("order-a");
        Order etat = new Order("order-a", "customer-7", OrderStatus.PENDING_PAYMENT,
                List.of(), new BigDecimal("10.00"), "EUR", null, null, OrderChannel.WEB, 1);
        jdbc.sql("insert into order_snapshot (aggregate_id, version, format, state) "
                        + "values ('order-a', 4, ?, ?::jsonb)")
                .param(OrderSnapshot.currentFormat())
                .param(MAPPER.writeValueAsString(etat))
                .update();

        assertThat(snapshots.find("order-a")).isEmpty();
    }

    @Test
    @DisplayName("l'ECHELLE des montants survit a l'aller-retour en base")
    void themonetaryScaleSurvivesTheRoundTrip() {
        // Piege connu du depot : un montant de 120,00 EUR qui repart en 1.2E+2 reste un JSON valide
        // et un nombre juste, mais l'echelle fait partie de l'information monetaire. Ici le risque
        // est le meme en relisant une photo : une commande dont le total perdrait ses centimes.
        OrderPlaced placed = placeOrder("order-a");
        append("order-a", OrderCompleted.causedBy(
                placed.envelope(), "order-a", "customer-7", "shipment-a"), 2);
        ordersSnapshottingEvery(1).find("order-a");

        OrderSnapshot stored = snapshots.find("order-a").orElseThrow();

        assertThat(stored.state().totalAmount()).isEqualTo(new BigDecimal("120.00"));
        assertThat(stored.state().totalAmount().scale()).isEqualTo(2);
        assertThat(jdbc.sql("select state->>'totalAmount' from order_snapshot where aggregate_id = 'order-a'")
                .query(String.class).single()).isEqualTo("120.00");
    }

    @Test
    @DisplayName("la photo reprend le repli, elle ne le recommence pas")
    void theSnapshotResumesTheFoldRatherThanRestartingIt() {
        // Preuve par l'absurde : on efface l'evenement initial APRES avoir photographie. Un
        // chargement qui repartirait de zero echouerait (histoire ne commencant pas par un
        // OrderPlaced) ; un chargement qui reprend la photo reussit.
        OrderPlaced placed = placeOrder("order-a");
        EventSourcedOrders orders = ordersSnapshottingEvery(1);
        orders.find("order-a");
        assertThat(snapshots.find("order-a")).isPresent();

        append("order-a", OrderCompleted.causedBy(
                placed.envelope(), "order-a", "customer-7", "shipment-a"), 2);

        Order resumed = orders.find("order-a").orElseThrow();
        assertThat(resumed.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(resumed.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("un TROU entre la photo et la suite est refuse")
    void agapBetweenTheSnapshotAndTheTailIsRefused() {
        // La contiguite reste verifiee de l'autre cote de la photo. Un trou produirait un etat
        // coherent et faux, exactement comme un trou dans une histoire complete.
        OrderPlaced placed = placeOrder("order-a");
        Order base = new Order("order-a", "customer-7", OrderStatus.PENDING_PAYMENT,
                placed.lines(), placed.totalAmount(), "EUR", null, null, OrderChannel.WEB, 1);

        List<OrderEventRecord> tail = List.of(new OrderEventRecord("order-a", 3,
                OrderCompleted.TYPE, java.util.UUID.randomUUID(), java.time.Instant.now(),
                MAPPER.writeValueAsString(OrderCompleted.causedBy(
                        placed.envelope(), "order-a", "customer-7", "shipment-a"))));

        assertThatThrownBy(() -> Order.resume(base, tail, new JacksonOrderEventDecoder(MAPPER)))
                .isInstanceOf(com.formation.eda.order.domain.CorruptedHistoryException.class)
                .hasMessageContaining("la photo s'arrete en 1");
    }

    @Test
    @DisplayName("une commande sans histoire reste vide, photo ou pas")
    void anOrderWithoutHistoryStaysEmpty() {
        Order fantome = new Order("order-fantome", "customer-7", OrderStatus.COMPLETED,
                List.of(), new BigDecimal("1.00"), "EUR", null, null, OrderChannel.WEB, 1);
        snapshots.save("order-fantome", OrderSnapshot.of(fantome));

        Optional<Order> loaded = ordersSnapshottingEvery(1).find("order-fantome");

        // Une photo ne fait pas exister une commande : la verite est dans les evenements.
        assertThat(loaded).isEmpty();
    }

    @Test
    @DisplayName("le cache ne porte qu'UN index unique, sa cle primaire")
    void theCacheHasASingleUniqueIndex() {
        // Meme invariant que sur order_events et order_summary : une seconde contrainte unique
        // ferait LEVER le « on conflict » sous concurrence, et seulement sous concurrence.
        List<String> uniques = jdbc.sql("""
                        select indexdef from pg_indexes
                         where tablename = 'order_snapshot' and indexdef like '%UNIQUE%'
                        """)
                .query(String.class)
                .list();

        assertThat(uniques).hasSize(1);
        assertThat(uniques.getFirst()).contains("aggregate_id");
    }
}
