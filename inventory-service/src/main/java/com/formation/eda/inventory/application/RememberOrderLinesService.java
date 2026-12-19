package com.formation.eda.inventory.application;

import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.inventory.domain.OrderLineSnapshot;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

/**
 * Cas d'usage « retenir les lignes d'une commande ».
 *
 * <p>Ce service ne reserve rien a la reception d'un {@code OrderPlaced} : il <b>note</b>. La
 * reservation attend le paiement, et c'est un choix de la saga — reserver avant de payer
 * obligerait a liberer du stock a chaque refus de paiement
 * ({@code docs/saga-commande.md} §5.1).
 *
 * <p>Il n'y a donc volontairement <b>aucun evenement publie</b> ici. C'est le seul traitement de
 * toute la saga dans ce cas, et c'est ce qui rend acceptable qu'un {@code OrderPlaced} arrive
 * apres son {@code PaymentAuthorized} : la projection se remplit, et l'etage de retry du paiement
 * refera la tentative.
 */
public class RememberOrderLinesService {

    private static final Logger log = LoggerFactory.getLogger(RememberOrderLinesService.class);

    private final OrderLinesProjection lines;

    public RememberOrderLinesService(OrderLinesProjection lines) {
        this.lines = lines;
    }

    @Transactional
    public void remember(OrderPlaced order) {
        boolean fresh = lines.remember(order.orderId(), order.lines().stream()
                .map(line -> new OrderLineSnapshot(line.sku(), line.quantity()))
                .toList());

        if (fresh) {
            log.info("lignes retenues commande={} lignes={}",
                    order.orderId(), order.lines().size());
        } else {
            log.info("commande {} deja connue, projection inchangee", order.orderId());
        }
    }
}
