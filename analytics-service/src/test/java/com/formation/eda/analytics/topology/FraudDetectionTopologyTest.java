package com.formation.eda.analytics.topology;

import com.formation.eda.analytics.infrastructure.stream.FraudDetectionTopology;
import com.formation.eda.analytics.infrastructure.stream.OccurredAtExtractor;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.BuiltInDslStoreSuppliers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La detection de rafale, <b>sans broker</b>.
 *
 * <p>Chaque verification de la phase 9 avait coute un demarrage reel : environ cinq minutes, une
 * ardoise a nettoyer, et un resultat dependant de l'entrelacement des partitions. Le
 * {@link TopologyTestDriver} supprime les trois : il execute la vraie topologie, en un seul
 * thread, et livre les records <b>dans l'ordre</b>. C'est ce qui permet enfin d'epingler la
 * semantique de {@code SlidingWindows}, decouverte au broker en deux executions contradictoires
 * (17 rejets et 4 alertes, puis 110 rejets et 0 alerte).
 *
 * <p><b>Deux proprietes sont indispensables</b> et recopient l'{@code application.yml} :
 * {@code dsl.store.suppliers.class} — sans quoi le driver tenterait RocksDB, indisponible en
 * Windows ARM64 — et {@code default.timestamp.extractor}, sans quoi le temps du flux serait celui
 * du record et non celui de l'evenement.
 */
class FraudDetectionTopologyTest {

    private static final String IN = "orders-in";
    private static final String OUT = "alerts-out";

    /** Les instants EXACTS des cinq commandes de `cust-lat2`, mesurees au broker en P9-T5. */
    private static final Instant T0 = Instant.parse("2026-12-19T12:16:05.343Z");
    private static final List<Instant> CUST_LAT2 = List.of(
            T0,
            T0.plusMillis(975),
            T0.plusMillis(1755),
            T0.plusMillis(2520),
            T0.plusMillis(3289));

    /** La taille de fenetre de la topologie, relue a la source et non recopiee. */
    private static final Duration WINDOW = FraudDetectionTopology.WINDOW_SIZE;

    private TopologyTestDriver driver;

    @AfterEach
    void closeDriver() {
        if (this.driver != null) {
            this.driver.close();
        }
    }

    @Test
    @DisplayName("cinq commandes en 3,3 s dessinent neuf fenetres, dont une qui les voit toutes")
    void theFiveOrdersDrawNineWindows() {
        // Seuil a 2, le minimum accepte, pour observer presque toutes les fenetres : ce sont
        // leurs comptes qui sont l'objet du test. Les deux fenetres a 1 sont donc hors champ.
        Map<Instant, Integer> windows = finalCountPerWindow(run(2, CUST_LAT2));

        assertThat(windows.values())
                .as("les fenetres arriere montent 2->5, les fenetres avant redescendent 4->2")
                .containsExactly(2, 3, 4, 5, 4, 3, 2);
        // Les fenetres ARRIERE commencent 60 s avant leur record, les fenetres AVANT une
        // milliseconde apres : d'ou deux blocs nettement separes dans le temps.
        assertThat(windows.keySet()).first().isEqualTo(CUST_LAT2.get(1).minus(WINDOW));
        // La derniere est la fenetre AVANT de la TROISIEME commande, pas de la quatrieme : celle
        // de la quatrieme ne verrait que la cinquieme, donc 1, donc sous le seuil.
        assertThat(windows.keySet()).last().isEqualTo(CUST_LAT2.get(2).plusMillis(1));
    }

    @Test
    @DisplayName("au seuil de 3, cinq fenetres alertent")
    void theThresholdKeepsFiveWindows() {
        // Exactement ce que le broker avait publie pour ce client en P9-T5 : n = 3, 4, 5, 4, 3.
        assertThat(finalCountPerWindow(run(3, CUST_LAT2)).values())
                .containsExactly(3, 4, 5, 4, 3);
    }

    @Test
    @DisplayName("une meme fenetre alerte PLUSIEURS fois : une par mise a jour, pas une par fenetre")
    void theSameWindowAlertsSeveralTimes() {
        // WHY: c'est la propriete la plus couteuse de ce dispositif, et elle ne se voit qu'ici.
        // Une fenetre franchit le seuil, emet, puis grandit et emet de nouveau. Au broker le cache
        // de records coalesce une partie de ces mises a jour, donc le NOMBRE d'alertes observe
        // la-bas n'est pas une propriete de la topologie : c'est un artefact de cache. Le driver,
        // lui, a un cache nul, donc il montre la verite non coalescee.
        List<KeyValue<String, String>> emissions = run(3, CUST_LAT2);

        assertThat(emissions).hasSize(6);
        assertThat(finalCountPerWindow(emissions)).hasSize(5);
        // La fenetre AVANT de la premiere commande est celle qui emet deux fois : elle atteint 3
        // a la quatrieme commande, puis 4 a la cinquieme.
        assertThat(emissions).filteredOn(kv -> kv.key.endsWith(CUST_LAT2.getFirst()
                        .plusMillis(1).toString()))
                .extracting(kv -> kv.value).containsExactly("3", "4");
    }

    @Test
    @DisplayName("la fenetre AVANT commence a t+1 ms, donc elle exclut la commande qui la cree")
    void theForwardWindowExcludesItsOwnRecord() {
        // WHY: c'est l'ecart d'UNE milliseconde qui avait fait plafonner le compte a 4 au broker,
        // et qui s'etait alors lu comme un defaut. C'en est la semantique : chaque record cree une
        // fenetre arriere [t - taille, t] et une fenetre avant [t + 1 ms, t + 1 ms + taille].
        Instant t = Instant.parse("2026-12-19T12:00:00.000Z");
        Map<Instant, Integer> windows = finalCountPerWindow(run(2, List.of(t, t.plusMillis(1))));

        // La fenetre arriere de la SECONDE commande voit les deux ; celle de la premiere n'en voit
        // qu'une, et la fenetre avant de la premiere commence a t+1 ms — ou vit la seconde.
        assertThat(windows).containsOnlyKeys(t.plusMillis(1).minus(WINDOW));
        assertThat(windows.values()).containsExactly(2);
    }

    @Test
    @DisplayName("sous le seuil, rien n'est emis")
    void nothingIsEmittedBelowTheThreshold() {
        assertThat(run(3, CUST_LAT2.subList(0, 2))).isEmpty();
    }

    @Test
    @DisplayName("deux clients ne se melangent pas")
    void theTwoCustomersStaySeparate() {
        try (TopologyTestDriver d = driver(3)) {
            TestInputTopic<String, DomainEvent> in = inputTopic(d);
            // Trois commandes chacun, entrelacees : si le re-clage par client etait faux, aucun
            // des deux n'atteindrait le seuil, ou l'un compterait les commandes de l'autre.
            for (int i = 0; i < 3; i++) {
                in.pipeInput("order-a" + i, order("cust-a", T0.plusMillis(i * 500L)));
                in.pipeInput("order-b" + i, order("cust-b", T0.plusMillis(i * 500L + 100)));
            }
            List<KeyValue<String, String>> out = outputTopic(d).readKeyValuesToList();

            assertThat(out).extracting(kv -> kv.key.split("@")[0])
                    .containsOnly("cust-a", "cust-b");
            assertThat(out).extracting(kv -> kv.value).containsOnly("3");
        }
    }

    /**
     * Fait tourner la topologie sur une suite d'instants pour un meme client.
     *
     * @param threshold le seuil d'alerte
     * @param instants  les instants des commandes, dans l'ordre
     * @return les fenetres emises, cle {@code <client>@<debut de fenetre>} et valeur le compte
     */
    private List<KeyValue<String, String>> run(int threshold, List<Instant> instants) {
        this.driver = driver(threshold);
        TestInputTopic<String, DomainEvent> in = inputTopic(this.driver);
        for (int i = 0; i < instants.size(); i++) {
            in.pipeInput("order-" + i, order("cust-lat2", instants.get(i)));
        }
        return outputTopic(this.driver).readKeyValuesToList();
    }

    /**
     * Reduit une suite d'emissions au COMPTE FINAL de chaque fenetre, ordonne par debut.
     *
     * <p>Une fenetre emet a chaque mise a jour : la suite brute compte donc les mises a jour, pas
     * les fenetres. C'est cette reduction qui rend la forme du fenetrage comparable d'une
     * execution a l'autre.
     *
     * @param emissions les records emis, cle {@code <client>@<debut de fenetre>}
     * @return le compte final par debut de fenetre, du plus ancien au plus recent
     */
    private static Map<Instant, Integer> finalCountPerWindow(
            List<KeyValue<String, String>> emissions) {
        Map<Instant, Integer> byWindow = new TreeMap<>();
        for (KeyValue<String, String> kv : emissions) {
            byWindow.put(Instant.parse(kv.key.split("@")[1]), Integer.valueOf(kv.value));
        }
        return byWindow;
    }

    private TopologyTestDriver driver(int threshold) {
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, DomainEvent> source = builder.stream(IN,
                Consumed.with(Serdes.String(), new TestDomainEventSerde()));

        // La VRAIE fonction, celle que le binder appelle : le test n'en reconstruit pas une copie.
        new FraudDetectionTopology(threshold, Duration.ofMinutes(5))
                .fraudDetection()
                .apply(source)
                // Projection en texte : le puits de production serialise en Confluent, ce qui
                // exigerait un registre et ne dirait rien de plus sur le fenetrage.
                .map((customerId, event) -> KeyValue.pair(
                        customerId + "@" + windowStartOf(event),
                        String.valueOf(((com.formation.eda.events.fraud.FraudSuspected) event)
                                .orderCount())))
                .to(OUT, Produced.with(Serdes.String(), Serdes.String()));

        return new TopologyTestDriver(builder.build(), props());
    }

    private static String windowStartOf(DomainEvent event) {
        return ((com.formation.eda.events.fraud.FraudSuspected) event).windowStart().toString();
    }

    private TestInputTopic<String, DomainEvent> inputTopic(TopologyTestDriver d) {
        return d.createInputTopic(IN, Serdes.String().serializer(),
                new TestDomainEventSerde().serializer());
    }

    private TestOutputTopic<String, String> outputTopic(TopologyTestDriver d) {
        return d.createOutputTopic(OUT, Serdes.String().deserializer(),
                Serdes.String().deserializer());
    }

    private static Properties props() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-fraud");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        // WHY: sans ce fournisseur, le driver cree un store RocksDB — indisponible en Windows
        // ARM64 (CLAUDE.md §5). Meme ligne que dans l'application.yml, et pour la meme raison.
        props.put(StreamsConfig.DSL_STORE_SUPPLIERS_CLASS_CONFIG,
                BuiltInDslStoreSuppliers.InMemoryDslStoreSuppliers.class.getName());
        // WHY: le temps du flux doit etre celui de l'EVENEMENT. Les instants pipes ci-dessous ne
        // sont pas passes comme horodatage de record : ils vivent dans l'enveloppe.
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG,
                OccurredAtExtractor.class.getName());
        return props;
    }

    /**
     * Une commande a un instant CHOISI.
     *
     * <p>Les fabriques d'{@code OrderPlaced} posent {@code occurredAt} elles-memes, ce qui rend
     * tout test de fenetrage impossible : l'enveloppe est donc construite a la main, seule facon
     * de fixer le temps de l'evenement.
     */
    private static OrderPlaced order(String customerId, Instant at) {
        String orderId = "order-" + UUID.randomUUID();
        return new OrderPlaced(
                new EventEnvelope(UUID.randomUUID(), OrderPlaced.TYPE, at, "corr-test", null,
                        orderId, OrderPlaced.VERSION),
                orderId, customerId,
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("10.00"))),
                new BigDecimal("10.00"), "EUR", OrderChannel.WEB);
    }
}
