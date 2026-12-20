package com.formation.eda.events.inventory;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * Le stock reserve pour une commande annulee a ete rendu disponible.
 *
 * <p><b>La compensation de {@code StockReserved}</b>, et comme toute compensation de ce projet,
 * elle n'est pas un {@code rollback} : la reservation a existe, d'autres commandes ont pu echouer
 * pendant qu'elle tenait l'article, et la liberer est un <b>second mouvement</b>, pas l'effacement
 * du premier.
 *
 * <p><b>Un evenement par article</b>, comme {@code StockReserved} : l'atomicite est dans la
 * transaction Postgres, la granularite est dans les evenements ({@code docs/saga-commande.md}
 * §6.3). Une commande de trois lignes rend donc trois faits, potentiellement sur trois partitions.
 *
 * <p><b>Il n'apparait que sur le chemin de l'EXPIRATION</b> (§5.3). Sur le chemin de la rupture de
 * stock (§5.2), la reservation est tout ou rien : quand une ligne manque, aucune n'a ete posee, et
 * il n'y a jamais rien a liberer.
 *
 * @param quantity la quantite rendue, qui est celle qui avait ete prise. Dans l'evenement et non
 *                 deduite d'une relecture du stock : un lecteur doit pouvoir constater le
 *                 mouvement sans interroger {@code inventory-service}.
 */
public record StockReleased(
        EventEnvelope envelope,
        String orderId,
        String sku,
        int quantity) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "StockReleased";

    public StockReleased {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(sku, "sku");
        if (quantity <= 0) {
            // Liberer zero article n'est pas une liberation : c'est un bug de calcul qui se
            // lirait comme une compensation reussie.
            throw new IllegalArgumentException("quantity doit etre > 0, recu : " + quantity);
        }
    }

    /**
     * @param cause l'enveloppe de l'{@code OrderCancelled} qui a demande de defaire.
     *              L'{@code aggregateId} est le {@code sku} et non la commande, exactement comme
     *              pour {@code StockReserved} : c'est l'article qui ordonne, et c'est lui que
     *              l'outbox sequence.
     */
    public static StockReleased causedBy(EventEnvelope cause,
                                         String orderId,
                                         String sku,
                                         int quantity) {
        return new StockReleased(
                EventEnvelope.causedBy(TYPE, sku, VERSION, cause),
                orderId,
                sku,
                quantity);
    }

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
