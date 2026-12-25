package com.formation.eda.order.application;

import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderEventDecoder;
import com.formation.eda.order.domain.OrderEventStore;

import java.util.Optional;

/**
 * Lit une commande en <b>rejouant</b> son histoire (P8-T2).
 *
 * <p>Trois lignes de code, et c'est voulu : tout ce qui est difficile est ailleurs. Le store
 * garantit l'ordre des sequences, le decodeur transforme un payload en evenement, et l'agregat
 * refuse une histoire qu'il ne peut pas replier fidelement. Cette classe ne fait que les mettre
 * bout a bout — si elle grossissait, c'est qu'une regle serait en train de glisser hors du domaine.
 *
 * <p><b>Ce n'est PAS le chemin de lecture de l'application.</b> Rejouer toute l'histoire a chaque
 * {@code GET} est exactement ce que P8-T4 (projection) et P8-T7 (snapshots) existent pour eviter.
 * Ce service sert au chemin d'<b>ecriture</b> — charger l'agregat pour decider, ce dont P8-T3 aura
 * besoin — et au diagnostic.
 */
public class EventSourcedOrders {

    private final OrderEventStore store;
    private final OrderEventDecoder decoder;

    public EventSourcedOrders(OrderEventStore store, OrderEventDecoder decoder) {
        this.store = store;
        this.decoder = decoder;
    }

    /**
     * @return vide si la commande n'a aucune histoire
     * @throws com.formation.eda.order.domain.CorruptedHistoryException si l'histoire existe mais
     *         ne permet pas de reconstruire un etat sur lequel on puisse decider quoi que ce soit
     */
    public Optional<Order> find(String orderId) {
        return Order.rebuild(store.load(orderId), decoder);
    }
}
