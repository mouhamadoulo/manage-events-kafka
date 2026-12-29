package com.formation.eda.order.application;

import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSnapshot;
import com.formation.eda.order.domain.OrderSnapshotStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Optional;

/**
 * Lit une commande en rejouant son histoire, en partant d'une photographie quand il y en a une
 * d'utilisable (P8-T2, P8-T7).
 *
 * <p><b>Ce n'est PAS le chemin de lecture de l'application.</b> {@code GET /orders/{id}} passe par la
 * projection (P8-T5) et ne touche jamais cette classe. Ce service sert au chemin d'<b>ecriture</b> —
 * charger l'agregat pour decider — a la reconstruction de la projection (P8-T6) et au diagnostic.
 * La distinction compte pour la suite : {@link #find} <b>ecrit</b> (il remplit un cache), ce qui
 * serait inacceptable sur le chemin de lecture HTTP et qui est la norme pour un cache.
 *
 * <p><b>LA PHOTOGRAPHIE EST UN CACHE, JAMAIS UNE VERITE.</b> Vider {@code order_snapshot} ne change
 * aucun resultat de cette classe, seulement son cout — et un test l'exige. Trois consequences
 * tenues ici :
 * <ul>
 *   <li>une photo dont l'<b>empreinte de forme</b> ne correspond plus est ignoree, parce qu'une
 *       photo perimee est pire que pas de photo : elle sert un etat silencieusement amput&eacute;
 *       des champs que les evenements sautes auraient renseignes ;
 *   <li>une photo <b>en avance</b> sur l'histoire — l'event store a ete purge sous elle — est
 *       ignoree : reprendre un repli sur une base dont on ne sait pas ou elle s'arrete produirait
 *       un etat coherent et faux ;
 *   <li>l'<b>echec d'ecriture</b> d'une photo est avale. Un cache qui fait echouer une lecture est
 *       pire que pas de cache.
 * </ul>
 */
public class EventSourcedOrders {

    private static final Logger log = LoggerFactory.getLogger(EventSourcedOrders.class);

    /**
     * Nombre d'evenements replies au-dela duquel une nouvelle photo est prise.
     *
     * <p>Le seuil porte sur les evenements <b>replies pendant cette lecture</b>, et non sur la
     * version absolue de l'agregat. Une regle du type {@code version % N == 0} raterait toute
     * version qui n'est pas un multiple exact : un agregat charge en version 51 avec un seuil de 50
     * ne serait jamais photographie, et replierait 51 evenements a chaque lecture, pour toujours.
     */
    public static final int DEFAULT_SNAPSHOT_EVERY = 50;

    private final OrderEventStore store;
    private final OrderEventDecoder decoder;
    private final OrderSnapshotStore snapshots;
    private final int snapshotEvery;

    public EventSourcedOrders(OrderEventStore store,
                              OrderEventDecoder decoder,
                              OrderSnapshotStore snapshots) {
        this(store, decoder, snapshots, DEFAULT_SNAPSHOT_EVERY);
    }

    public EventSourcedOrders(OrderEventStore store,
                              OrderEventDecoder decoder,
                              OrderSnapshotStore snapshots,
                              int snapshotEvery) {
        if (snapshotEvery < 1) {
            throw new IllegalArgumentException("un seuil de photographie vaut au moins 1 : " + snapshotEvery);
        }
        this.store = store;
        this.decoder = decoder;
        this.snapshots = snapshots;
        this.snapshotEvery = snapshotEvery;
    }

    /**
     * @return vide si la commande n'a aucune histoire
     * @throws com.formation.eda.order.domain.CorruptedHistoryException si l'histoire existe mais
     *         ne permet pas de reconstruire un etat sur lequel on puisse decider quoi que ce soit
     */
    public Optional<Order> find(String orderId) {
        // WHY lastSequence en premier, soit une requete de plus. C'est ce qui permet de distinguer
        // « aucun evenement apres la photo » de « l'histoire a ete purgee sous la photo » : dans les
        // deux cas loadFrom rend une liste vide. Sans cette borne, une photo en avance serait servie
        // comme un etat valide pour un agregat dont les evenements n'existent plus. La requete est
        // un max() sur la cle primaire, donc elle se paie sur l'index, pas sur la table.
        long last = store.lastSequence(orderId);
        if (last == 0) {
            return Optional.empty();
        }

        Optional<OrderSnapshot> usable = snapshots.find(orderId)
                .filter(OrderSnapshot::isUsable)
                .filter(snapshot -> isNotAhead(orderId, snapshot, last));

        if (usable.isEmpty()) {
            Order order = Order.rebuild(store.load(orderId), decoder).orElseThrow(
                    () -> new IllegalStateException(
                            "histoire de %s vide alors que sa derniere sequence vaut %d"
                                    .formatted(orderId, last)));
            snapshotIfWorthIt(orderId, order, last);
            return Optional.of(order);
        }

        Order base = usable.get().state();
        List<OrderEventRecord> tail = store.loadFrom(orderId, base.version());
        Order order = Order.resume(base, tail, decoder);
        snapshotIfWorthIt(orderId, order, tail.size());
        return Optional.of(order);
    }

    private boolean isNotAhead(String orderId, OrderSnapshot snapshot, long last) {
        if (snapshot.state().version() <= last) {
            return true;
        }
        log.warn("photo de {} en avance sur l'histoire : version {} contre derniere sequence {} — "
                        + "photo ignoree, repli integral",
                orderId, snapshot.state().version(), last);
        return false;
    }

    private void snapshotIfWorthIt(String orderId, Order order, long replayed) {
        if (replayed < snapshotEvery) {
            return;
        }
        try {
            snapshots.save(orderId, OrderSnapshot.of(order));
        } catch (RuntimeException e) {
            // AVALE, et c'est le point : une photo est un cache. La lecture a deja reussi, et la
            // faire echouer maintenant transformerait une optimisation en panne. Au WARN, parce que
            // le systeme continue de fonctionner — simplement plus lentement.
            log.warn("photo de {} non ecrite en version {} — lecture servie par repli integral",
                    orderId, order.version(), e);
        }
    }
}
