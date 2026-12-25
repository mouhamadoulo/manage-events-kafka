package com.formation.eda.order.application;

import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.domain.ProjectionOutcome;

import java.util.Optional;

/**
 * Alimente la projection de lecture a partir de l'histoire (P8-T4).
 *
 * <p><b>Il replie l'histoire ENTIERE a chaque fois, et ce n'est pas une etourderie.</b> Appliquer
 * un evenement « en incremental » sur la ligne en place supposerait que cette ligne soit exacte et
 * que l'evenement arrive dans l'ordre — deux hypotheses qu'un systeme a redelivrance ne garantit
 * pas. Replier depuis la source rend le resultat independant de l'ordre d'arrivee et du nombre de
 * livraisons : projeter deux fois, ou projeter a contretemps, donne le meme etat. Le cout est reel
 * et assume : c'est exactement ce que P8-T7 (snapshots) viendra reduire.
 *
 * <p><b>Aucun curseur global.</b> Le read-model est par commande, donc le seul ordre qui compte est
 * celui des sequences d'un agregat — deja garanti par la cle primaire de {@code order_events}.
 * Retenir « jusqu'ou la projection a lu » par un {@code recorded_at} serait faux : cette colonne
 * vaut {@code now()}, l'heure de <b>debut de transaction</b>, donc une transaction longue ecrit une
 * ligne anterieure a des lignes deja commitees, et un curseur temporel la sauterait pour toujours.
 * C'est le raisonnement de {@code V103} sur le {@code bigserial}, repose avec un horodatage.
 */
public class OrderProjector {

    private final EventSourcedOrders orders;
    private final OrderSummaryStore summaries;

    public OrderProjector(EventSourcedOrders orders, OrderSummaryStore summaries) {
        this.orders = orders;
        this.summaries = summaries;
    }

    /**
     * Reconstruit la projection d'une commande depuis son histoire.
     *
     * <p>Une histoire que l'agregat refuse de replier fait <b>lever</b>, et la projection en place
     * est laissee intacte : une projection perimee est moins trompeuse qu'une projection effacee —
     * et bien moins qu'une projection a moitie ecrite.
     *
     * @throws com.formation.eda.order.domain.CorruptedHistoryException si l'histoire ne permet pas
     *         de reconstruire un etat
     */
    public ProjectionOutcome project(String orderId) {
        Optional<Order> order = orders.find(orderId);
        if (order.isEmpty()) {
            return ProjectionOutcome.NO_HISTORY;
        }
        return summaries.save(OrderSummary.of(order.get()))
                ? ProjectionOutcome.PROJECTED
                : ProjectionOutcome.UNCHANGED;
    }
}
