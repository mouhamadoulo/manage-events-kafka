package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.CustomerBurst;
import com.formation.eda.analytics.domain.OrderPlacement;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.fraud.FraudSuspected;
import com.formation.eda.events.order.OrderPlaced;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.state.WindowStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.function.Function;

/**
 * P9-T5 — plus de N commandes du meme client en une minute donne un {@link FraudSuspected}.
 *
 * <p><b>Pourquoi une fenetre GLISSANTE, et pas celle de P9-T2.</b> Les deux repondent a des
 * questions differentes, et prendre l'une pour l'autre donne un resultat plausible et faux. Une
 * fenetre sautante decoupe le temps en tranches fixes pour repondre a « combien sur les cinq
 * dernieres minutes » : c'est un indicateur, et le decoupage est arbitraire par rapport aux
 * evenements. Une rafale, elle, est une question sur les <b>ecarts</b> — « ces commandes sont-
 * elles a moins d'une minute les unes des autres » — et un decoupage fixe la manquerait chaque
 * fois qu'elle chevauche deux tranches : trois commandes a 11:59:50, 11:59:55 et 12:00:05 sont
 * une rafale evidente que deux tranches horaires couperaient en 2 + 1. {@link SlidingWindows}
 * cree ses fenetres <b>a partir des records</b>, donc exactement la ou il y en a.
 *
 * <p><b>La consequence a accepter</b> : une rafale de N commandes produit plusieurs fenetres,
 * donc plusieurs alertes pour le meme fait. C'est mesure en fin de tache plutot que suppose.
 *
 * <p><b>Ce que cette alerte n'est pas.</b> Un read-side en retard sur la verite : il lit un
 * topic, il ne tient aucun verrou, et il peut se tromper. Aucun service ne doit bloquer une
 * commande dessus. Meme posture que le verdict de P9-T4.
 */
@Configuration
public class FraudDetectionTopology {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectionTopology.class);

    /** Nom explicite : un store anonyme prend un nom genere, illisible dans la liste des topics. */
    public static final String BURST_STORE = "orders-by-customer-1m";

    public static final String REPARTITION = "orders-by-customer";

    /**
     * L'ecart maximal entre deux commandes d'une meme rafale.
     *
     * <p>Une fenetre glissante est {@code [t - ecart, t]}, <b>bornes comprises des deux cotes</b>
     * — a la difference d'une fenetre sautante, ouverte a droite. Deux commandes separees
     * d'exactement une minute sont donc dans la meme fenetre.
     */
    private static final Duration DIFFERENCE = Duration.ofMinutes(1);

    /**
     * Le retard tolere.
     *
     * <p>Non nul, et pour une raison mesuree en P9-T2 : le re-clage par client impose un topic de
     * repartition, et un record y est reecrit dans l'ordre du <b>traitement</b>. Au rejeu d'un
     * historique, l'ordre des instants d'evenement n'est donc plus garanti, et une tolerance
     * nulle ferait jeter en silence les records arrivant apres que le temps du flux a avance —
     * 93 rejets de ce genre avaient ete constates en P9-T2.
     */
    private static final Duration GRACE = Duration.ofMinutes(5);

    private final int threshold;

    public FraudDetectionTopology(
            @Value("${eda.analytics.fraud.threshold:3}") int threshold) {
        if (threshold < 2) {
            throw new IllegalArgumentException(
                    "eda.analytics.fraud.threshold doit etre >= 2, recu : " + threshold);
        }
        this.threshold = threshold;
    }

    /**
     * Une {@code Function} et non un {@code Consumer} : c'est la premiere topologie du depot qui
     * <b>produit</b>. Le binder relie sa sortie a {@code fraudDetection-out-0}.
     */
    @Bean
    public Function<KStream<String, DomainEvent>, KStream<String, DomainEvent>> fraudDetection() {
        return this::detect;
    }

    private KStream<String, DomainEvent> detect(KStream<String, DomainEvent> orders) {
        return orders
                .filter((orderId, event) -> event instanceof OrderPlaced)
                // Re-clage par client : c'est lui l'agregat de la question posee, alors que le
                // topic est cle par commande.
                .map((orderId, event) -> {
                    OrderPlaced placed = (OrderPlaced) event;
                    return KeyValue.pair(placed.customerId(),
                            new OrderPlacement(placed.orderId(),
                                    placed.envelope().occurredAt()));
                })
                .repartition(Repartitioned.<String, OrderPlacement>as(REPARTITION)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(new OrderPlacementSerde()))
                .groupByKey(Grouped.with("burst-group", Serdes.String(),
                        new OrderPlacementSerde()))
                .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(DIFFERENCE, GRACE))
                .aggregate(CustomerBurst::empty,
                        (customerId, placement, burst) -> burst.forCustomer(customerId)
                                .with(placement.orderId(), placement.occurredAt()),
                        Materialized.<String, CustomerBurst, WindowStore<Bytes, byte[]>>as(
                                        BURST_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new CustomerBurstSerde()))
                .toStream()
                .filter((window, burst) -> burst != null && burst.count() >= threshold)
                .map((window, burst) -> {
                    FraudSuspected alert = FraudSuspected.detected(
                            burst.customerId(),
                            burst.orderIds(),
                            window.window().startTime(),
                            window.window().endTime(),
                            threshold);
                    log.warn("[FRAUDE] {} : {} commandes en {} s (seuil {}) entre {} et {} — {}",
                            LogSafe.oneLine(burst.customerId()), burst.count(),
                            DIFFERENCE.toSeconds(), threshold,
                            window.window().startTime(), window.window().endTime(),
                            burst.orderIds().stream().map(LogSafe::oneLine).toList());
                    // La cle du record de sortie est le customerId, comme partitionKey() de
                    // l'evenement : deux alertes du meme client restent ordonnees.
                    return KeyValue.pair(alert.partitionKey(), (DomainEvent) alert);
                });
    }
}
