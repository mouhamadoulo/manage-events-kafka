package com.formation.eda.shipping.application;

import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Cas d'usage « retenir les articles attendus d'une commande ».
 *
 * <p>Aucun evenement publie : ce service <b>note</b>, il n'expedie pas. Une commande passee n'est
 * pas une commande payee, et encore moins une commande servie.
 *
 * <p>C'est cette note qui rend acceptable qu'un {@code StockReserved} arrive avant son
 * {@code OrderPlaced} : la projection se remplit, et l'etage de retry refait la tentative.
 */
public class RememberOrderScopeService {

    private static final Logger log = LoggerFactory.getLogger(RememberOrderScopeService.class);

    private final OrderScopeProjection orders;

    public RememberOrderScopeService(OrderScopeProjection orders) {
        this.orders = orders;
    }

    @Transactional
    public void remember(OrderPlaced order) {
        // Un LinkedHashSet, donc DEDUPLIQUE : rien n'interdit a une commande de porter deux lignes
        // sur le meme sku. Les compter deux fois rendrait la commande ineligible pour toujours,
        // puisqu'un seul StockReserved arriverait pour cet article (§6.3 : tout ou rien par
        // commande, un fait par article).
        Set<String> skus = new LinkedHashSet<>(order.lines().stream().map(OrderLine::sku).toList());

        if (orders.remember(order.orderId(), skus)) {
            log.info("commande {} attendue sur {} article(s) : {}",
                    order.orderId(), skus.size(), skus);
        } else {
            log.info("commande {} deja connue, projection inchangee", order.orderId());
        }
    }
}
