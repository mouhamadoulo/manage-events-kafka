package com.formation.eda.shipping.domain;

import java.util.Set;

/**
 * Les articles deja reserves d'une commande, un par ligne.
 *
 * <p><b>Pourquoi une table et non un compteur.</b> Une commande de 3 articles recoit 3
 * {@code StockReserved} sur jusqu'a 3 partitions, dans un ordre quelconque, et chacun peut etre
 * relivre. Incrementer un compteur ferait atteindre 3 avec deux articles sur trois des qu'un
 * evenement est rejoue — depuis la DLT, apres un rebalancing, ou simplement par la livraison « au
 * moins une fois » de Kafka. Compter les {@code sku} <b>distincts</b> est la seule forme
 * idempotente ({@code docs/saga-commande.md} §6.2).
 */
public interface ReservationLedger {

    /**
     * Note qu'un article est reserve pour cette commande.
     *
     * @return {@code true} si c'est la premiere fois, {@code false} si l'article etait deja note
     */
    boolean record(String orderId, String sku, int quantity);

    /** Les articles deja reserves. Jamais null ; vide si la commande est inconnue. */
    Set<String> reservedSkus(String orderId);
}
