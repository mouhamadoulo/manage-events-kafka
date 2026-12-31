package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.kafka.observability.LogSafe;
import com.formation.eda.analytics.domain.RevenueSnapshot;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderPlaced;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.function.Consumer;

/**
 * La topologie d'analyse de {@code shop.order.events.v1}.
 *
 * <p>Deux branches a ce jour, sur le meme flux source :
 * <ol>
 *   <li><b>P9-T1</b> — journalisation de chaque evenement, qui a servi a prouver le cablage ;</li>
 *   <li><b>P9-T2</b> — chiffre d'affaires commande par fenetre de 5 minutes, par devise.</li>
 * </ol>
 *
 * <p><b>La difference de fond avec les cinq services de la saga</b> (ADR-002) n'est pas la
 * syntaxe, c'est l'unite de travail. Un {@code @KafkaListener} recoit UN record et decide ; ici
 * on decrit une fois pour toutes un graphe, et le moteur Streams le fait tourner avec son thread,
 * ses state stores et ses topics internes.
 *
 * <p><b>Le nom de la methode est de la configuration.</b> Il donne le nom des bindings
 * ({@code orderEventsAnalytics-in-0}) et de {@code spring.cloud.function.definition}. Le renommer
 * ne casse aucune compilation et coupe la consommation : {@code StreamWiringTest} fait echouer
 * le build a la place.
 */
@Configuration
public class OrderEventsTopology {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsTopology.class);

    /** Nom du state store des fenetres. Il devient interrogeable en P9-T6. */
    public static final String REVENUE_STORE = "revenue-by-currency-5m";

    /**
     * Taille de la fenetre, et pas de glissement.
     *
     * <p><b>Pourquoi une fenetre SAUTANTE et non {@code SlidingWindows}.</b> « Glissante » en
     * francais d'affaires veut dire : le CA des 5 dernieres minutes, rafraichi souvent. Cela se
     * traduit par une fenetre de 5 minutes qui avance par pas d'une minute — chaque evenement
     * tombe donc dans 5 fenetres qui se chevauchent. {@code SlidingWindows}, dans l'API Kafka,
     * designe tout autre chose : des fenetres definies par les ECARTS entre records, creees a la
     * volee autour de chaque evenement, pour repondre a « ces evenements sont-ils a moins de 5
     * minutes les uns des autres ». C'est le bon outil pour une detection de rafale (ce sera
     * P9-T5), pas pour un indicateur rafraichi a pas regulier.
     *
     * <p>Le cout du chevauchement est reel et se mesure : avec un pas d'une minute, le state
     * store garde 5 fois plus de fenetres qu'une fenetre fixe, et le changelog recoit 5 ecritures
     * par evenement au lieu d'une. C'est precisement ce que P9-T7 ira regarder.
     */
    private static final Duration WINDOW = Duration.ofMinutes(5);
    private static final Duration ADVANCE = Duration.ofMinutes(1);

    /**
     * Periode de grace : un evenement en retard de moins d'une minute est encore compte.
     *
     * <p>C'est un reglage METIER, pas technique : il arbitre entre justesse et fraicheur. Zero
     * grace donne un chiffre immediat et faux des qu'un evenement arrive dans le desordre ; une
     * grace longue donne un chiffre juste que personne n'a le temps d'attendre. Au-dela, le
     * record est <b>ecarte en silence</b> — c'est la rancon du temps d'evenement, et le sujet de
     * P9-T9.
     */
    private static final Duration GRACE = Duration.ofMinutes(1);

    @Bean
    public Consumer<KStream<String, DomainEvent>> orderEventsAnalytics() {
        return stream -> {
            trace(stream);
            aggregateRevenue(stream);
        };
    }

    /**
     * Branche 1 (P9-T1) : {@code peek} et non {@code foreach}, parce que {@code peek} laisse
     * passer le flux et que {@code foreach} est terminal.
     */
    private void trace(KStream<String, DomainEvent> stream) {
        stream.peek((orderId, event) -> {
            if (event == null) {
                log.warn("[streams] record a valeur nulle sur la cle {} — inattendu sur un topic "
                        + "en retention par duree", LogSafe.oneLine(orderId));
                return;
            }
            log.debug("[streams] {} cle={} occurredAt={}",
                LogSafe.oneLine(event.envelope().eventType()), LogSafe.oneLine(orderId),
                event.envelope().occurredAt());
        });
    }

    /**
     * Branche 2 (P9-T2) : le CA commande, par devise, par fenetre de 5 minutes.
     *
     * <p><b>Ce que ce chiffre est, et ce qu'il n'est pas.</b> C'est le CA <b>commande</b>, pris a
     * {@code OrderPlaced}. Ce n'est pas le CA realise : une commande annulee reste comptee.
     * {@code OrderCancelled} ne porte aucun montant — le soustraire exigerait de se souvenir du
     * montant de chaque commande, donc une table d'etat, donc P9-T3/P9-T4. Mieux vaut un
     * indicateur dont le nom dit la limite qu'un « chiffre d'affaires » qui melange les deux.
     *
     * <p><b>Le changement de cle force une REPARTITION.</b> La cle du topic est l'{@code orderId}
     * ; agreger par devise impose de reclefer, et Kafka Streams ne peut garantir qu'une devise
     * soit traitee par un seul thread qu'en reecrivant le flux dans un topic interne. C'est
     * automatique et invisible dans le code — et c'est la que naissent les topics que personne
     * n'a declares (P9-T7).
     *
     * <p><b>Pourquoi on fait transiter un {@link RevenueSnapshot} et non l'{@link OrderPlaced}.</b>
     * Le topic de repartition serait alors un topic d'evenements metier, et avec
     * {@code TopicRecordNameStrategy} le nom du topic fait partie du sujet au Schema Registry
     * (CLAUDE.md §5) : il faudrait enregistrer un sujet pour un topic interne dont le nom porte
     * l'application.id. En reduisant tout de suite a l'agregat, le topic interne ne transporte
     * qu'un etat prive, serialise par {@link RevenueSnapshotSerde} — aucun contrat, aucun sujet.
     * L'agregation devient au passage un simple {@code reduce} associatif.
     */
    private void aggregateRevenue(KStream<String, DomainEvent> stream) {
        stream.filter((orderId, event) -> event instanceof OrderPlaced)
                .map((orderId, event) -> {
                    OrderPlaced placed = (OrderPlaced) event;
                    return KeyValue.pair(
                            placed.currency(),
                            RevenueSnapshot.of(placed.currency(), placed.totalAmount()));
                })
                // Le nom donne a Grouped nomme le topic de repartition. Sans lui, Kafka Streams
                // le nomme par un compteur de position dans le graphe (KSTREAM-KEY-SELECT-0000...)
                // : toute insertion d'un operateur en amont decalerait les numeros, donc
                // changerait le nom du topic, donc perdrait l'etat. Nommer, c'est figer.
                .groupByKey(Grouped.with(
                        "revenue-by-currency", Serdes.String(), new RevenueSnapshotSerde()))
                .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW, GRACE).advanceBy(ADVANCE))
                .reduce(RevenueSnapshot::plus,
                        Materialized.<String, RevenueSnapshot, WindowStore<Bytes, byte[]>>as(
                                        REVENUE_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new RevenueSnapshotSerde()))
                .toStream()
                .peek((windowedCurrency, snapshot) -> log.info(
                        "[CA] {} [{} -> {}] commandes={} total={} panier_moyen={}",
                        windowedCurrency.key(),
                        windowedCurrency.window().startTime(),
                        windowedCurrency.window().endTime(),
                        snapshot.orders(),
                        snapshot.total().toPlainString(),
                        snapshot.averageBasket().toPlainString()));
    }
}
