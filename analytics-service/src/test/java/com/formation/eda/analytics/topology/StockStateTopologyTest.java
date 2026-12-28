package com.formation.eda.analytics.topology;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.formation.eda.analytics.domain.StockLevel;
import com.formation.eda.analytics.infrastructure.stream.OccurredAtExtractor;
import com.formation.eda.analytics.infrastructure.stream.StockStateTopology;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockStateChanged;
import java.time.Instant;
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
 * La table d'etats du stock, <b>sans broker</b> (P9-T10).
 *
 * <p>Ce que ces tests epinglent, et que rien d'autre ne garde : la semantique de
 * <b>remplacement</b> d'une table, par opposition au repliement de {@link StockEnrichmentTopologyTest}.
 * Le meme SKU qui recoit deux etats n'additionne rien — le second efface le premier — et c'est
 * exactement ce qui rend le resultat un stock plutot qu'un mouvement net.
 *
 * <p><b>La source est declaree ici en {@code builder.table()}</b>, comme le binder le fait en
 * voyant le type {@code KTable} du parametre. C'est le seul endroit ou ce choix est verifiable
 * hors configuration ; {@code StreamWiringTest} garde l'autre moitie, le type declare par la
 * methode {@code @Bean}.
 */
@DisplayName("table d'etats du stock par SKU")
class StockStateTopologyTest {

    private static final String STATE_IN = "stock-state-in";
    private static final Instant T0 = Instant.parse("2026-12-28T10:00:00Z");

    private TopologyTestDriver driver;
    private ListAppender<ILoggingEvent> logs;
    private Logger topologyLogger;

    @BeforeEach
    void startDriver() {
        StreamsBuilder builder = new StreamsBuilder();
        new StockStateTopology().stockState().accept(
                builder.table(STATE_IN, Consumed.with(Serdes.String(),
                        new TestDomainEventSerde())));

        this.driver = new TopologyTestDriver(builder.build(), props());

        this.logs = new ListAppender<>();
        this.logs.start();
        this.topologyLogger = (Logger) LoggerFactory.getLogger(StockStateTopology.class);
        this.topologyLogger.addAppender(this.logs);
        this.topologyLogger.setLevel(Level.INFO);
    }

    @AfterEach
    void closeDriver() {
        this.topologyLogger.detachAppender(this.logs);
        this.driver.close();
    }

    @Test
    @DisplayName("un etat devient un stock absolu dans le store")
    void aStateBecomesAnAbsoluteStock() {
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));

        StockLevel level = store().get("SKU-1");

        assertThat(level.sku()).isEqualTo("SKU-1");
        assertThat(level.available()).isEqualTo(8);
        assertThat(level.reserved()).isEqualTo(2);
        assertThat(level.onHand()).as("disponible + reserve").isEqualTo(10);
        // L'instant retenu est celui du FAIT, pas celui de la publication ni de la lecture.
        assertThat(level.observedAt()).isEqualTo(T0);
    }

    @Test
    @DisplayName("le second etat REMPLACE le premier, il ne s'y ajoute pas")
    void theSecondStateReplacesTheFirst() {
        // LE test de la tache. Une agregation de deltas additionnerait 8 et 6 ; une table
        // remplace. Si cette topologie etait batie sur un KStream agrege par erreur, ce test
        // echouerait — et c'est le seul endroit ou la difference se voit sans broker.
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));
        topic().pipeInput("SKU-1", state("SKU-1", 6, 4, T0.plusSeconds(1)));

        assertThat(store().get("SKU-1").available()).isEqualTo(6);
        assertThat(store().get("SKU-1").reserved()).isEqualTo(4);
        assertThat(store().get("SKU-1").observedAt()).isEqualTo(T0.plusSeconds(1));
    }

    @Test
    @DisplayName("zero disponible est un etat, pas une absence")
    void zeroIsAState() {
        topic().pipeInput("SKU-VIDE", state("SKU-VIDE", 0, 5, T0));

        StockLevel level = store().get("SKU-VIDE");

        // Un article epuise mais entierement promis. C'est l'etat le plus interessant a publier,
        // et le distinguer d'une cle absente est tout l'objet du 404 cote API.
        assertThat(level.available()).isZero();
        assertThat(level.reserved()).isEqualTo(5);
        assertThat(level.onHand()).isEqualTo(5);
    }

    @Test
    @DisplayName("une cle jamais vue est ABSENTE, et non a zero")
    void anUnseenKeyIsAbsent() {
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));

        // Un article dont rien n'a jamais ete publie n'a pas un stock nul : il a un stock
        // inconnu. C'est ce que l'amorcage du topic existe pour corriger.
        assertThat(store().get("SKU-2")).isNull();
    }

    @Test
    @DisplayName("chaque SKU a son propre etat")
    void eachSkuHasItsOwnState() {
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));
        topic().pipeInput("SKU-2", state("SKU-2", 1, 0, T0.plusSeconds(1)));
        topic().pipeInput("SKU-1", state("SKU-1", 7, 3, T0.plusSeconds(2)));

        assertThat(store().get("SKU-1").available()).isEqualTo(7);
        assertThat(store().get("SKU-2").available()).isEqualTo(1);
    }

    @Test
    @DisplayName("un type etranger au topic est ecarte, en WARN, sans effacer la cle")
    void aForeignTypeIsSkippedWithoutDeletingTheKey() {
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));
        // Un delta sur le topic d'etat : le cas « ajouter un type a un topic ne touche aucune
        // ligne du code de ses consumers ». La cle NE DOIT PAS disparaitre — un mapValues qui
        // rendrait null ici poserait une pierre tombale et effacerait le stock de l'article.
        topic().pipeInput("SKU-1", new StockReserved(
                envelope(StockReserved.TYPE, "SKU-1", StockReserved.VERSION, T0.plusSeconds(1)),
                "order-1", "SKU-1", 3));

        assertThat(store().get("SKU-1")).isNotNull();
        assertThat(store().get("SKU-1").available()).as("l'etat connu est intact").isEqualTo(8);
        assertThat(this.logs.list)
                .filteredOn(event -> event.getLevel() == Level.WARN)
                .singleElement()
                .satisfies(event -> assertThat(event.getFormattedMessage())
                        .contains("type inattendu")
                        .contains("StockReserved"));
    }

    @Test
    @DisplayName("une pierre tombale RETIRE la cle de la table")
    void aTombstoneRemovesTheKey() {
        topic().pipeInput("SKU-1", state("SKU-1", 8, 2, T0));
        assertThat(store().get("SKU-1")).isNotNull();

        // Une valeur nulle sur un topic compacte est une suppression deliberee, et elle doit
        // atteindre la table — d'ou le predicat qui la laisse passer. C'est le pendant du test
        // precedent : un type etranger ne supprime pas, une pierre tombale si. Ce depot n'en
        // publie aucune sur ce topic, mais la table doit l'honorer si elle en recoit une.
        topic().pipeInput("SKU-1", null);

        assertThat(store().get("SKU-1")).isNull();
    }

    private TestInputTopic<String, DomainEvent> topic() {
        return this.driver.createInputTopic(STATE_IN, Serdes.String().serializer(),
                new TestDomainEventSerde().serializer());
    }

    private KeyValueStore<String, StockLevel> store() {
        return this.driver.getKeyValueStore(StockStateTopology.STOCK_STATE_STORE);
    }

    private static StockStateChanged state(String sku, int available, int reserved, Instant at) {
        // WHY l'enveloppe a la main : les fabriques de common-events posent occurredAt elles-memes
        // (Instant.now()), ce qui rend tout test dependant du temps du flux inecrivable par elles
        // (CLAUDE.md §5).
        return new StockStateChanged(
                envelope(StockStateChanged.TYPE, sku, StockStateChanged.VERSION, at),
                sku, available, reserved);
    }

    private static EventEnvelope envelope(String type, String aggregateId, int version,
            Instant at) {
        return new EventEnvelope(UUID.randomUUID(), type, at, "corr-test", null, aggregateId,
                version);
    }

    private static Properties props() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-stock-state");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        // Sans ce reglage, le driver cree un store RocksDB — indisponible en Windows ARM64, et le
        // test echoue sur UnsatisfiedLinkError loin de sa cause (CLAUDE.md §5).
        props.put(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG,
                BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers.class.getName());
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG,
                OccurredAtExtractor.class.getName());
        return props;
    }
}
