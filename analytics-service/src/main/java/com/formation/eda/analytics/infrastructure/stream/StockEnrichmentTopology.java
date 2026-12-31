package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.kafka.observability.LogSafe;
import com.formation.eda.analytics.domain.OrderLineDemand;
import com.formation.eda.analytics.domain.StockCheck;
import com.formation.eda.analytics.domain.StockPosition;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

/**
 * P9-T3 et P9-T4 — la KTable des positions de stock par SKU, et le join qui en enrichit les
 * lignes de commande.
 *
 * <p><b>Pourquoi les deux taches vivent dans la MEME fonction.</b> Un {@code KTable} est un objet
 * d'un {@code StreamsBuilder} donne : il ne se joint que dans la topologie qui l'a construit. Or
 * depuis P9-T3 chaque fonction du binder est une instance {@code KafkaStreams} a part entiere
 * avec son propre {@code application.id} — la table ne pouvait donc pas etre jointe depuis la
 * fonction du CA. Restaient deux chemins : reconstruire la table dans une seconde fonction, au
 * prix d'une agregation et d'un changelog en double, ou faire de cette fonction une
 * {@link BiConsumer} a deux entrees. Le second ne duplique rien, et il rend visible la contrainte
 * elle-meme.
 *
 * <p><b>Le join impose le co-partitionnement, et c'est lui qui dicte toute la forme.</b> La table
 * est clee par SKU ; {@code shop.order.events.v1} est clee par {@code orderId}. Il faut donc
 * re-cler le flux des commandes — et comme une commande porte N lignes, le re-clage est un
 * {@code flatMap} : une commande entre, N demandes sortent. D'ou un topic de repartition, celui
 * que P9-T3 avait justement evite. Les deux topics ont 3 partitions (CLAUDE.md §2), donc le
 * co-partitionnement tient ; s'il ne tenait pas, Kafka Streams leverait une
 * {@code TopologyException} au demarrage — c'est l'un des rares defauts de cette famille a etre
 * bruyant, et il n'a donc pas besoin de garde-fou.
 *
 * <p><b>Ce join n'est PAS temporellement correct, et ce n'est pas un choix.</b> Un join
 * stream-table non versionne lit la table telle qu'elle est au moment du <b>traitement</b>, pas a
 * l'instant de l'evenement : rejouer l'historique ne redonne donc pas les memes verdicts. La
 * correction temporelle passerait par un <i>versioned state store</i>, et
 * {@code org.apache.kafka.streams.state.Stores} de kafka-streams 4.4.0 n'en offre qu'une forme,
 * {@code persistentVersionedKeyValueStore}, adossee a
 * {@code RocksDbVersionedKeyValueBytesStoreSupplier} (verifie par {@code javap}) — <b>aucune
 * variante en memoire</b>. Sur ce poste en Windows ARM64, ou RocksDB ne se charge pas
 * (CLAUDE.md §5), la correction temporelle du join est donc <b>indisponible</b>. C'est le meme
 * defaut de reproductibilite qu'en P9-T2, par un autre chemin.
 *
 * <p><b>Et le verdict n'autorise rien</b> : voir {@link StockCheck}, qui porte la raison en
 * detail. La decision de reserver appartient a {@code inventory-service}, sous verrou.
 */
@Configuration
public class StockEnrichmentTopology {

    /**
     * Nom du state store, et donc du changelog
     * ({@code <application.id>-<store>-changelog}).
     *
     * <p>Nomme explicitement : un nom positionnel genere par le DSL se decale des qu'on insere un
     * operateur en amont, et le store change alors de nom sans qu'une ligne le dise. P9-T6 ira
     * l'interroger par ce nom.
     */
    public static final String STOCK_STORE = "stock-by-sku";

    /** Nom du topic de repartition des lignes re-clees, fige pour la meme raison. */
    public static final String ORDER_LINES_REPARTITION = "order-lines-by-sku";

    private static final Logger log = LoggerFactory.getLogger(StockEnrichmentTopology.class);

    /**
     * @param inventory {@code -in-0}, {@code shop.inventory.events.v1} : alimente la table
     * @param orders    {@code -in-1}, {@code shop.order.events.v1} : enrichi par la table
     */
    @Bean
    public BiConsumer<KStream<String, DomainEvent>, KStream<String, DomainEvent>>
            stockEnrichment() {
        return (inventory, orders) -> enrichOrders(orders, stockPositions(inventory));
    }

    /**
     * P9-T3 : la table, repliee depuis les deltas.
     *
     * <p>{@code groupByKey} et non {@code groupBy} : le topic est deja partitionne par SKU, qui
     * est la cle de l'agregat, donc aucune repartition de ce cote. Et {@code aggregate} plutot
     * que {@code builder.table()} parce que les evenements sont des deltas et non des etats —
     * {@link StockPosition} porte le raisonnement complet.
     */
    private KTable<String, StockPosition> stockPositions(KStream<String, DomainEvent> inventory) {
        KTable<String, StockPosition> positions = inventory
                .groupByKey(Grouped.with("stock-by-sku-group", Serdes.String(),
                        new DomainEventSerde()))
                .aggregate(
                        StockPosition::empty,
                        (sku, event, position) -> fold(position.forSku(sku), event),
                        Materialized.<String, StockPosition, KeyValueStore<Bytes, byte[]>>as(
                                        STOCK_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new StockPositionSerde()));

        // WHY LogSafe sur le SKU : c'est la CLE du record, qu'aucun JSON Schema ne valide (un
        // schema porte sur la valeur), et que LabProducerController fixe librement. Voir
        // LogSafe pour le detail.
        positions.toStream().peek((sku, position) -> log.info(
                "[STOCK] {} net={} reservations={} liberations={} refus={} "
                        + "dernier_dispo_connu={} a={}",
                LogSafe.oneLine(sku), position.reservedNet(), position.reservations(),
                position.releases(), position.refusals(), position.lastKnownAvailable(),
                position.lastEventAt()));

        return positions;
    }

    /** P9-T4 : une commande entre, N lignes re-clees par SKU en sortent, chacune confrontee. */
    private void enrichOrders(KStream<String, DomainEvent> orders,
            KTable<String, StockPosition> positions) {
        orders.filter((orderId, event) -> event instanceof OrderPlaced)
                .flatMap((orderId, event) -> explode((OrderPlaced) event))
                // WHY explicite plutot que la repartition implicite du join : le DSL la
                // creerait de toute facon (le flatMap a change la cle), mais sous un nom
                // POSITIONNEL, qui se decale des qu'un operateur est insere en amont. Le
                // topic changerait alors de nom en silence, et l'ancien resterait sur le
                // broker.
                .repartition(Repartitioned.<String, OrderLineDemand>as(ORDER_LINES_REPARTITION)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(new OrderLineDemandSerde()))
                // leftJoin et NON join, et la difference a ete mesuree avant d'etre choisie.
                //
                // WHY: un join interne ne produit RIEN pour une ligne dont le SKU n'a aucune
                // position. Mesure sur l'historique : 34 lignes jointes, et SKU-2, SKU-4,
                // SKU-7 et SKU-LIVE entierement absents de la sortie — des lignes de commande
                // bien reelles, perdues sans un mot. Or ce sont precisement les plus
                // interessantes : un article commande dont l'inventaire n'a jamais rien dit est
                // une anomalie, pas un non-evenement. Le leftJoin les conserve avec une
                // position vide, que le verdict SANS_POSITION nomme.
                .leftJoin(positions,
                        (demand, position) -> new StockCheck(demand,
                                position == null ? StockPosition.empty(demand.sku()) : position),
                        Joined.with(Serdes.String(), new OrderLineDemandSerde(),
                                new StockPositionSerde()))
                .peek((sku, check) -> report(check));
    }

    /**
     * Eclate une commande en une demande par ligne.
     *
     * <p>La cle de sortie est le SKU : c'est ce re-clage qui rend le join possible, et c'est lui
     * qui coute le topic de repartition.
     */
    private List<KeyValue<String, OrderLineDemand>> explode(OrderPlaced placed) {
        List<KeyValue<String, OrderLineDemand>> demands = new ArrayList<>(placed.lines().size());
        for (OrderLine line : placed.lines()) {
            demands.add(KeyValue.pair(line.sku(), new OrderLineDemand(
                    placed.orderId(), line.sku(), line.quantity(),
                    placed.envelope().occurredAt())));
        }
        return demands;
    }

    /**
     * Journalise le verdict, en WARN quand il est defavorable.
     *
     * <p>L'age de la preuve accompagne toujours le verdict : sans lui, un {@code SUFFISANT}
     * calcule sur une observation vieille de plusieurs jours se lit comme un fait courant.
     */
    private void report(StockCheck check) {
        OrderLineDemand demand = check.demand();
        String message = "[STOCK+CMD] {} x{} pour {} -> {} (dernier_dispo_connu={}, "
                + "preuve_agee_de_s={}, net_reserve={})";
        // WHY LogSafe sur sku ET orderId : le sku n'est contraint a l'entree que par
        // @NotBlank @Size(max = 64) et le schema par minLength/maxLength — aucune classe de
        // caracteres ; l'orderId est la cle du record, qu'aucun schema ne couvre.
        Object[] args = {LogSafe.oneLine(demand.sku()), demand.quantity(),
                LogSafe.oneLine(demand.orderId()), check.verdict(),
                check.knownAvailable(), check.evidenceAgeSeconds(),
                check.position().reservedNet()};

        if (check.verdict() == StockCheck.Verdict.INSUFFISANT) {
            log.warn(message, args);
        } else {
            log.info(message, args);
        }
    }

    /**
     * Replie un evenement dans la position.
     *
     * <p><b>Un type inconnu est journalise, pas fatal.</b> Lever bloquerait la partition pour un
     * evenement qui ne concerne pas cette table, et la saga a deja montre qu'un evenement
     * parfaitement valide parti en DLT « se fait passer pour une panne » (CLAUDE.md §5). Mais le
     * passer en silence serait pire a l'envers : ajouter un type a un topic ne touche aucune
     * ligne du code de ses consumers, donc rien ne signalerait que cette table a cesse d'etre
     * complete.
     */
    private StockPosition fold(StockPosition position, DomainEvent event) {
        return switch (event) {
            case StockReserved e -> position.reserved(e.quantity(), e.envelope().occurredAt());
            case StockReleased e -> position.released(e.quantity(), e.envelope().occurredAt());
            case StockUnavailable e ->
                    position.refused(e.requested(), e.available(), e.envelope().occurredAt());
            default -> {
                log.warn("[STOCK] type non replie sur {} : {}. La position de ce SKU n'est plus "
                                + "complete tant que ce type n'est pas traite ici.",
                        LogSafe.oneLine(position.sku()),
                        LogSafe.oneLine(event.envelope().eventType()));
                yield position;
            }
        };
    }
}
