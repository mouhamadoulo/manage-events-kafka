package com.formation.eda.order.domain;

/**
 * Les cinq etats de l'agregat {@code Order} ({@code docs/saga-commande.md} §2).
 *
 * <p>Un seul service porte cet etat : {@code order-service}. Les autres portent le leur — paiement,
 * stock, expedition — et ne connaissent pas celui de la commande. C'est ce qui fait de cette
 * enumeration la seule representation de « ou en est la saga », et c'est pourquoi elle vit dans le
 * domaine et non dans la couche de persistance.
 *
 * <p><b>Il n'y a pas d'etat {@code REFUNDING}.</b> Le remboursement est un fait du domaine
 * <i>paiement</i>, pas un etat de la commande : une commande annulee reste annulee, remboursee ou
 * non. Le suivre ici dupliquerait une information dont {@code payment-service} est deja
 * proprietaire, et deux representations du meme fait divergent toujours.
 *
 * <p>L'ordre de declaration est celui du chemin nominal, et {@link #rank()} s'en sert : il permet
 * de dire si un evenement arrive <b>trop tot</b> (son etat cible est devant) ou <b>trop tard</b>
 * (il est deja derriere) — la distinction dont depend tout le traitement du desordre entre topics
 * (§6.1).
 */
public enum OrderStatus {

    /** {@code OrderPlaced} ecrit, on attend le verdict du paiement. */
    PENDING_PAYMENT,

    /** Paiement autorise, on attend les n reservations de stock. */
    PENDING_STOCK,

    /** Stock reserve pour TOUTES les lignes, on attend l'expedition. */
    PENDING_SHIPMENT,

    /** Expedition creee : la saga a abouti. Terminal. */
    COMPLETED,

    /** La saga a echoue ou expire. Terminal, meme si des compensations restent en cours. */
    CANCELLED;

    /**
     * Un etat terminal ne se rouvre <b>jamais</b> ({@code docs/saga-commande.md} §6.4) : le client
     * a deja recu sa confirmation ou son annulation. Une reponse qui arrive apres se compense, elle
     * ne fait pas revenir en arriere.
     */
    public boolean isTerminal() {
        return this == COMPLETED || this == CANCELLED;
    }

    /**
     * Position sur le chemin nominal, pour comparer deux etats de ce chemin.
     *
     * <p>{@link #CANCELLED} n'est <b>pas</b> sur ce chemin : il est atteignable depuis n'importe
     * quel etat non terminal, et le comparer aux autres n'aurait aucun sens. Tout code qui appelle
     * cette methode doit donc avoir ecarte le cas terminal avant — d'ou l'exception plutot qu'une
     * valeur de repli, qui ferait passer un bug pour une comparaison.
     */
    public int rank() {
        if (this == CANCELLED) {
            throw new IllegalStateException(
                    "CANCELLED n'est pas sur le chemin nominal : aucun rang a comparer");
        }
        return ordinal();
    }
}
