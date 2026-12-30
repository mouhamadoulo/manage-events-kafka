package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.kafka.observability.LogSafe;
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
    /**
     * La taille de fenetre, <b>publique</b> : le store ne rend que le DEBUT de chaque fenetre.
     *
     * <p>Un lecteur du store doit donc en deduire la fin, et la seule facon honnete est de lire
     * cette constante — la recopier cote API ferait deux valeurs libres de diverger, et le
     * symptome serait une borne de fenetre fausse dans la reponse, qu'aucun test ne verrait.
     */
    public static final Duration WINDOW_SIZE = Duration.ofMinutes(1);

    private final int threshold;

    /**
     * Le retard tolere, <b>configurable</b>, et le reglage le plus consequent de cette topologie.
     *
     * <p>Le re-clage par client impose un topic de repartition, relu dans l'ordre du
     * <b>traitement</b> : au rejeu d'un historique, l'ordre des instants d'evenement n'est plus
     * garanti, et tout record arrivant apres que le temps du flux a depasse sa fenetre plus la
     * tolerance est jete <b>en silence</b>.
     *
     * <p><b>Et ce n'est pas une perte marginale : elle decide du resultat.</b> Mesure sur le meme
     * code et les memes donnees, a 5 minutes de tolerance, deux executions successives ont donne
     * <b>17 rejets et 4 alertes</b>, puis <b>110 rejets et 0 alerte</b>. L'ordre d'entrelacement
     * des partitions suffit a faire disparaitre entierement la detection, sans une erreur.
     *
     * <p>Le compromis n'a pas de bonne reponse universelle. Une tolerance qui couvre l'etendue
     * des donnees rend le rejeu reproductible, au prix de fenetres qui restent ouvertes
     * longtemps, donc d'un etat qui ne se libere pas — et le store est en memoire sur ce poste.
     * Une tolerance courte libere l'etat et convient a un flux temps reel, ou les records
     * arrivent a peu pres dans l'ordre. D'ou le reglage : court par defaut, long pour un rejeu.
     */
    private final Duration grace;

    public FraudDetectionTopology(
            @Value("${eda.analytics.fraud.threshold:3}") int threshold,
            @Value("${eda.analytics.fraud.grace:PT5M}") Duration grace) {
        if (threshold < 2) {
            throw new IllegalArgumentException(
                    "eda.analytics.fraud.threshold doit etre >= 2, recu : " + threshold);
        }
        this.threshold = threshold;
        this.grace = grace;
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
                .windowedBy(SlidingWindows.ofTimeDifferenceAndGrace(WINDOW_SIZE, grace))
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
                            burst.count(),
                            burst.orderIds(),
                            window.window().startTime(),
                            window.window().endTime(),
                            threshold);
                    log.warn("[FRAUDE] {} : {} commandes en {} s (seuil {}) entre {} et {} — {}{}",
                            LogSafe.oneLine(burst.customerId()), burst.count(),
                            WINDOW_SIZE.toSeconds(), threshold,
                            window.window().startTime(), window.window().endTime(),
                            burst.orderIds().stream().map(LogSafe::oneLine).toList(),
                            burst.truncated() ? " (echantillon partiel)" : "");
                    // La cle du record de sortie est le customerId, comme partitionKey() de
                    // l'evenement : deux alertes du meme client restent ordonnees.
                    return KeyValue.pair(alert.partitionKey(), (DomainEvent) alert);
                });
    }
}
