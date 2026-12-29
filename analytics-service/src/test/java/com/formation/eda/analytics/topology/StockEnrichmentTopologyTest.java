package com.formation.eda.analytics.topology;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.formation.eda.analytics.domain.StockCheck;
import com.formation.eda.analytics.domain.StockPosition;
import com.formation.eda.analytics.infrastructure.stream.OccurredAtExtractor;
import com.formation.eda.analytics.infrastructure.stream.StockEnrichmentTopology;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.state.BuiltInDslStoreSuppliers;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La table de stock et son join, <b>sans broker</b>.
 *
 * <p>Deux choses n'etaient verifiables qu'au broker jusqu'ici : le repliement des deltas en
 * position, et le sort d'une ligne de commande dont le SKU n'a <b>aucune</b> position — le cas
 * qui avait fait perdre 12 lignes sur 46 au {@code join} interne de P9-T4, dont quatre par une
 * course entre les deux entrees.
 *
 * <p><b>Pourquoi un appender de journal.</b> Cette topologie est un {@code BiConsumer} : elle se
 * termine par un {@code peek} qui journalise, donc elle n'a <b>aucun puits</b>. Le journal est sa
 * seule sortie observable, et c'est d'ailleurs en le lisant que le defaut de P9-T4 a ete trouve.
 * Le test entre donc par la meme porte, sans toucher au code de production.
 */
class StockEnrichmentTopologyTest {

    private static final String INVENTORY_IN = "inventory-in";
    private static final String ORDERS_IN = "orders-in";
    private static final Instant T0 = Instant.parse("2026-12-19T10:00:00Z");

    private TopologyTestDriver driver;
    private ListAppender<ILoggingEvent> logs;
    private Logger topologyLogger;

    @BeforeEach
    void startDriver() {
        StreamsBuilder builder = new StreamsBuilder();
        // WHY: l'ordre des deux entrees est celui du BiConsumer — inventaire d'abord, commandes
        // ensuite. Les deux ont le MEME type, donc les intervertir compilerait et brancherait
        // chaque topic sur le mauvais traitement, en silence (CLAUDE.md §5).
        new StockEnrichmentTopology().stockEnrichment().accept(
                builder.stream(INVENTORY_IN, Consumed.with(Serdes.String(),
                        new TestDomainEventSerde())),
                builder.stream(ORDERS_IN, Consumed.with(Serdes.String(),
                        new TestDomainEventSerde())));

        this.driver = new TopologyTestDriver(builder.build(), props());

        this.logs = new ListAppender<>();
        this.logs.start();
        this.topologyLogger = (Logger) LoggerFactory.getLogger(StockEnrichmentTopology.class);
        this.topologyLogger.addAppender(this.logs);
        this.topologyLogger.setLevel(Level.INFO);
    }

    @AfterEach
    void closeDriver() {
        this.topologyLogger.detachAppender(this.logs);
        this.driver.close();
    }

    @Test
    @DisplayName("les deltas se replient en position, dans le state store")
    void theDeltasFoldIntoAPosition() {
        TestInputTopic<String, DomainEvent> inventory = inventoryTopic();
        inventory.pipeInput("SKU-1", reserved("SKU-1", 4, T0));
        inventory.pipeInput("SKU-1", reserved("SKU-1", 3, T0.plusSeconds(1)));
        inventory.pipeInput("SKU-1", released("SKU-1", 2, T0.plusSeconds(2)));
        inventory.pipeInput("SKU-1", unavailable("SKU-1", 10, 0, T0.plusSeconds(3)));

        StockPosition position = store().get("SKU-1");

        assertThat(position.sku()).isEqualTo("SKU-1");
        assertThat(position.reservedNet()).as("4 + 3 - 2").isEqualTo(5);
        assertThat(position.reservations()).isEqualTo(2);
        assertThat(position.releases()).isEqualTo(1);
        assertThat(position.refusals()).isEqualTo(1);
        assertThat(position.lastKnownAvailable())
                .as("seul un refus renseigne le disponible observe")
                .isZero();
        assertThat(position.lastEventAt()).isEqualTo(T0.plusSeconds(3));
    }

    @Test
    @DisplayName("chaque SKU a sa propre position")
    void eachSkuHasItsOwnPosition() {
        TestInputTopic<String, DomainEvent> inventory = inventoryTopic();
        inventory.pipeInput("SKU-1", reserved("SKU-1", 4, T0));
        inventory.pipeInput("SKU-2", reserved("SKU-2", 1, T0.plusSeconds(1)));

        assertThat(store().get("SKU-1").reservedNet()).isEqualTo(4);
        assertThat(store().get("SKU-2").reservedNet()).isEqualTo(1);
    }

    @Test
    @DisplayName("une ligne dont le SKU n'a aucune position est CONSERVEE, et nommee")
    void theLineWithoutPositionIsKept() {
        // WHY: c'est la perte que le join interne faisait en silence. Un article commande dont
        // l'inventaire n'a jamais rien dit est precisement une anomalie, donc la ligne la plus
        // interessante du lot — la jeter revenait a jeter la seule qui meritait un regard.
        ordersTopic().pipeInput("order-1", order("order-1", "SKU-JAMAIS-VU", 2, T0));

        assertThat(verdicts()).containsExactly("[STOCK+CMD] SKU-JAMAIS-VU x2 pour order-1 -> "
                + StockCheck.Verdict.SANS_POSITION);
    }

    @Test
    @DisplayName("une commande a N lignes produit N confrontations, une par SKU")
    void theOrderWithManyLinesProducesOneCheckPerSku() {
        inventoryTopic().pipeInput("SKU-1", unavailable("SKU-1", 10, 7, T0));
        ordersTopic().pipeInput("order-1", new OrderPlaced(
                envelope(OrderPlaced.TYPE, "order-1", OrderPlaced.VERSION, T0.plusSeconds(1)),
                "order-1", "cust-1",
                List.of(new OrderLine("SKU-1", 3, new BigDecimal("10.00")),
                        new OrderLine("SKU-AUTRE", 1, new BigDecimal("5.00"))),
                new BigDecimal("35.00"), "EUR", OrderChannel.WEB));

        assertThat(verdicts()).containsExactly(
                "[STOCK+CMD] SKU-1 x3 pour order-1 -> " + StockCheck.Verdict.SUFFISANT,
                "[STOCK+CMD] SKU-AUTRE x1 pour order-1 -> " + StockCheck.Verdict.SANS_POSITION);
    }

    @Test
    @DisplayName("la table est lue a l'instant du TRAITEMENT, pas a celui de l'evenement")
    void theTableIsReadAtProcessingTime() {
        // WHY: les state stores VERSIONNES sont RocksDB uniquement, donc indisponibles ici
        // (CLAUDE.md §5). Un join stream-table lit donc la table telle qu'elle est quand la
        // commande est traitee. Ce test FIGE cette limite plutot que de la laisser surprendre :
        // la commande est anterieure a la position, et elle la voit quand meme.
        ordersTopic().pipeInput("order-tot", order("order-tot", "SKU-1", 1, T0));
        inventoryTopic().pipeInput("SKU-1", unavailable("SKU-1", 10, 9, T0.plusSeconds(60)));
        ordersTopic().pipeInput("order-tard", order("order-tard", "SKU-1", 1,
                T0.plusSeconds(1)));

        assertThat(verdicts()).containsExactly(
                "[STOCK+CMD] SKU-1 x1 pour order-tot -> " + StockCheck.Verdict.SANS_POSITION,
                // Meme instant d'evenement a une seconde pres, et pourtant un verdict different :
                // seul l'ordre de traitement les separe.
                "[STOCK+CMD] SKU-1 x1 pour order-tard -> " + StockCheck.Verdict.SUFFISANT);
    }

    /** Les verdicts journalises, reduits a ce qui est stable : SKU, quantite, commande, verdict. */
    private List<String> verdicts() {
        return this.logs.list.stream()
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.startsWith("[STOCK+CMD]"))
                .map(message -> message.substring(0, message.indexOf(" (")))
                .toList();
    }

    private KeyValueStore<String, StockPosition> store() {
        return this.driver.getKeyValueStore(StockEnrichmentTopology.STOCK_STORE);
    }

    private TestInputTopic<String, DomainEvent> inventoryTopic() {
        return this.driver.createInputTopic(INVENTORY_IN, Serdes.String().serializer(),
                new TestDomainEventSerde().serializer());
    }

    private TestInputTopic<String, DomainEvent> ordersTopic() {
        return this.driver.createInputTopic(ORDERS_IN, Serdes.String().serializer(),
                new TestDomainEventSerde().serializer());
    }

    private static Properties props() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-stock");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG,
                BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers.class.getName());
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG,
                OccurredAtExtractor.class.getName());
        return props;
    }

    private static EventEnvelope envelope(String type, String aggregateId, int version,
            Instant at) {
        return new EventEnvelope(UUID.randomUUID(), type, at, "corr-test", null, aggregateId,
                version);
    }

    private static StockReserved reserved(String sku, int quantity, Instant at) {
        return new StockReserved(envelope(StockReserved.TYPE, sku, StockReserved.VERSION, at),
                "order-1", sku, quantity);
    }

    private static StockReleased released(String sku, int quantity, Instant at) {
        return new StockReleased(envelope(StockReleased.TYPE, sku, StockReleased.VERSION, at),
                "order-1", sku, quantity);
    }

    private static StockUnavailable unavailable(String sku, int requested, int available,
            Instant at) {
        return new StockUnavailable(
                envelope(StockUnavailable.TYPE, sku, StockUnavailable.VERSION, at),
                "order-1", sku, requested, available);
    }

    private static OrderPlaced order(String orderId, String sku, int quantity, Instant at) {
        BigDecimal unit = new BigDecimal("10.00");
        return new OrderPlaced(envelope(OrderPlaced.TYPE, orderId, OrderPlaced.VERSION, at),
                orderId, "cust-1", List.of(new OrderLine(sku, quantity, unit)),
                unit.multiply(BigDecimal.valueOf(quantity)), "EUR", OrderChannel.WEB);
    }
}
