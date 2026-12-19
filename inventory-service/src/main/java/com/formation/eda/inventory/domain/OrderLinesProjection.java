package com.formation.eda.inventory.domain;

import java.util.List;

/**
 * Ce que ce service retient des commandes : leurs lignes, et rien d'autre.
 *
 * <p><b>WHY cette projection existe.</b> {@code inventory-service} reserve sur
 * {@code PaymentAuthorized}, qui ne porte <b>pas</b> les lignes de la commande — et il ne doit pas
 * les porter : le paiement n'a pas a raconter le detail d'un panier, et l'y mettre coupleraient
 * deux contrats. Les trois autres sorties seraient pires : appeler {@code order-service} en
 * synchrone reintroduit le couplage que ce projet refuse, partager sa base l'aggrave, et deviner
 * les lignes est impossible.
 *
 * <p>La reponse de l'architecture evenementielle est qu'<b>un service garde localement ce dont il
 * a besoin</b>. Ce service ecoute donc aussi {@code OrderPlaced}, et en retient les lignes. C'est
 * une duplication assumee : la verite du panier reste chez {@code order-service}, ceci n'en est
 * qu'une copie de travail.
 *
 * <p>Consequence directe, et c'est le piege §6.1 de {@code docs/saga-commande.md} : les deux
 * evenements viennent de <b>topics differents</b>, donc rien ne garantit leur ordre. Un
 * {@code PaymentAuthorized} peut arriver avant l'{@code OrderPlaced} qui le cause.
 */
public interface OrderLinesProjection {

    /**
     * @return vrai si les lignes viennent d'etre memorisees ; faux si cette commande etait deja
     *         connue, auquel cas rien n'a ete modifie. Un {@code OrderPlaced} relivre ne doit pas
     *         reecrire une projection qu'une reservation a peut-etre deja lue.
     */
    boolean remember(String orderId, List<OrderLineSnapshot> lines);

    /** @return les lignes connues, ou une liste vide si cette commande n'a pas encore ete vue. */
    List<OrderLineSnapshot> linesOf(String orderId);
}
