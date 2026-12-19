package com.formation.eda.shipping.domain;

import java.util.Set;

/**
 * Ce que ce service retient d'une commande : la <b>liste des articles attendus</b>, rien d'autre.
 *
 * <p>Pas les quantites, pas les prix, pas le client. Une expedition se declenche quand tous les
 * articles sont reserves : seul l'ensemble des {@code sku} repond a cette question, et un service
 * qui retient davantage se rend responsable de l'exactitude de ce qu'il n'utilise pas.
 *
 * <p>Alimentee par {@code OrderPlaced} (cf. ADR-005 : chaque participant se construit la
 * projection dont il a besoin, aucun appel synchrone entre participants).
 */
public interface OrderScopeProjection {

    /**
     * @return {@code true} si la commande vient d'etre apprise, {@code false} si elle etait deja
     *         connue — un {@code OrderPlaced} relivre ne doit rien changer.
     */
    boolean remember(String orderId, Set<String> skus);

    /**
     * @return les articles attendus, ou un ensemble <b>vide</b> si la commande est inconnue. Le
     *         vide n'est pas une erreur ici : c'est le desordre entre topics, et l'appelant en
     *         fait une attente.
     */
    Set<String> expectedSkus(String orderId);
}
