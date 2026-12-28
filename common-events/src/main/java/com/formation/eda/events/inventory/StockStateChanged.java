package com.formation.eda.events.inventory;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * L'etat du stock d'un article, apres un mouvement : <b>un etat, pas un delta</b>.
 *
 * <p><b>C'est toute la difference avec {@link StockReserved} et {@link StockReleased}</b>, qui
 * disent « 3 ont ete reserves » et jamais « il en reste 3 ». Un delta ne se lit qu'en le
 * combinant a tous ceux qui le precedent : il faut donc les avoir tous, et un topic en retention
 * par duree ne le garantit pas — la position de P9-T3 passe sous zero des qu'une liberation
 * survit a la reservation qu'elle annule. Un etat, lui, se suffit : le dernier record d'un SKU
 * donne son stock <b>absolu</b>, quoi qu'il soit arrive avant.
 *
 * <p><b>D'ou un topic COMPACTE</b> ({@code shop.inventory.state.v1}, cle = {@code sku}). La
 * compaction garde la derniere valeur par cle indefiniment, ce qui est exactement la semantique
 * d'un etat — et ce serait destructeur sur un topic de deltas, ou perdre un record intermediaire
 * fausse la somme. Les deux topics de ce domaine ne sont donc pas redondants : ils ne portent pas
 * le meme genre de fait, et ils n'ont pas le droit a la meme politique de nettoyage.
 *
 * <p><b>Ce que cet evenement ne dit pas.</b> Il ne dit pas ce qui a bouge, ni pour quelle
 * commande : cela reste le role des deltas, qui portent {@code orderId} et {@code quantity}. Un
 * consommateur qui veut l'historique des mouvements lit {@code shop.inventory.events.v1} ; un
 * consommateur qui veut le stock courant lit celui-ci. C'est la raison d'etre des deux.
 *
 * <p><b>L'agregat reste l'ARTICLE</b>, comme pour les deltas : meme {@code aggregateId}, donc
 * meme sequence d'outbox, donc les etats d'un SKU sont publies dans l'ordre ou ils ont ete
 * decides. C'est indispensable ici plus qu'ailleurs : sur un topic compacte, le dernier record
 * ecrit est celui qui survit, et deux etats du meme article arrives dans le desordre laisseraient
 * le stock sur une valeur perimee <b>pour toujours</b>.
 *
 * @param available ce qu'on peut encore promettre, apres le mouvement
 * @param reserved  ce qui est promis mais pas encore expedie, apres le mouvement
 */
public record StockStateChanged(
        EventEnvelope envelope,
        String sku,
        int available,
        int reserved) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "StockStateChanged";

    public StockStateChanged {
        Objects.requireNonNull(envelope, "envelope");
        requireText(sku, "sku");
        // WHY >= 0 et non > 0 : zero est un etat parfaitement normal — un article epuise, ou un
        // article dont tout le stock est promis. C'est meme l'etat le plus interessant a
        // publier. Le negatif, lui, est refuse par les contraintes de la table (CHECK
        // stock_available_positive) : le laisser passer ici publierait un etat que la base
        // declare impossible.
        if (available < 0) {
            throw new IllegalArgumentException("available doit etre >= 0, recu : " + available);
        }
        if (reserved < 0) {
            throw new IllegalArgumentException("reserved doit etre >= 0, recu : " + reserved);
        }
    }

    /**
     * L'etat d'un article apres un mouvement provoque par un evenement de la saga.
     *
     * @param cause l'enveloppe de l'evenement qui a provoque le mouvement — le
     *              {@code PaymentAuthorized} d'une reservation, l'{@code OrderCancelled} d'une
     *              liberation. C'est la meme cause que le delta publie au meme instant, donc les
     *              deux records se rejoignent dans la trace.
     */
    public static StockStateChanged causedBy(EventEnvelope cause,
                                             String sku,
                                             int available,
                                             int reserved) {
        return new StockStateChanged(
                EventEnvelope.causedBy(TYPE, sku, VERSION, cause),
                sku,
                available,
                reserved);
    }

    /**
     * L'etat d'un article publie <b>sans mouvement</b> : l'amorcage du topic compacte.
     *
     * <p><b>WHY cette seconde fabrique, et pourquoi elle est racine.</b> Une table d'etats ne
     * connait que les cles dont elle a vu passer un record. Un article qui n'a pas bouge depuis
     * la creation du topic est donc <b>absent</b> de la table — pas a zero, absent — alors que la
     * base, elle, connait son stock depuis toujours. Un topic d'etat se peuple donc par une
     * publication initiale de l'existant, et c'est un acte distinct d'un mouvement.
     *
     * <p>{@link EventEnvelope#root} et non {@link EventEnvelope#continuing} : il n'y a ici
     * <b>aucune affaire en cours</b> a laquelle se rattacher. Un amorcage ne prolonge aucune
     * saga, ne repond a aucune commande ; c'est une photographie de la base prise sur demande.
     * Lui recopier le {@code correlationId} de la derniere commande ayant touche l'article
     * designerait une affaire qui n'a rien demande.
     */
    public static StockStateChanged snapshot(String sku, int available, int reserved) {
        return new StockStateChanged(
                EventEnvelope.root(TYPE, sku, VERSION),
                sku,
                available,
                reserved);
    }

    /**
     * Cle de partition : le {@code sku}, comme pour les deltas.
     *
     * <p>Sur un topic compacte ce n'est plus seulement une garantie d'ordre, c'est la cle de
     * <b>compaction</b> : c'est elle qui decide quels records s'effacent les uns les autres.
     */
    @Override
    public String partitionKey() {
        return sku;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " ne peut pas etre vide");
        }
    }
}
