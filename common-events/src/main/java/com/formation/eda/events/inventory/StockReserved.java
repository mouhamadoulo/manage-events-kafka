package com.formation.eda.events.inventory;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * Une quantite d'un article a ete reservee pour une commande.
 *
 * <p><b>Un fait par article, pour une decision par commande.</b> La reservation est tout ou rien :
 * {@code inventory-service} reserve toutes les lignes dans une seule transaction Postgres, ou
 * aucune. Mais les faits publies sont par {@code sku}, parce que c'est le domaine du stock qui
 * parle — et le stock d'un article ne sait rien des autres articles d'une commande. Les deux ne
 * se contredisent pas : l'atomicite est dans la base, la granularite est dans les evenements.
 *
 * <p><b>L'agregat est l'ARTICLE, pas la commande.</b> C'est le seul evenement de la saga dans ce
 * cas, et il porte toutes les consequences : la cle de partition est le {@code sku}, donc une
 * commande de 3 articles produit 3 evenements sur <b>jusqu'a 3 partitions differentes</b>, dans un
 * ordre quelconque. {@code order-service} doit compter les {@code sku} distincts reserves, jamais
 * incrementer un compteur (cf. {@code docs/saga-commande.md} §6.2).
 *
 * <p>WHY ne pas cleer sur {@code orderId} pour simplifier : deux commandes concurrentes sur le
 * meme article seraient alors traitees sur deux partitions, donc potentiellement en parallele, et
 * l'ordre des mouvements d'un meme stock serait perdu. L'ordre qui compte ici est celui de
 * l'article.
 *
 * @param quantity quantite reservee pour cette commande, sur cet article
 */
public record StockReserved(
        EventEnvelope envelope,
        String orderId,
        String sku,
        int quantity) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "StockReserved";

    public StockReserved {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(sku, "sku");
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity doit etre > 0, recu : " + quantity);
        }
    }

    /**
     * @param cause l'enveloppe du {@code PaymentAuthorized} qui a provoque la reservation.
     *              L'{@code aggregateId} de l'evenement produit est le {@code sku}, pas la
     *              commande : c'est lui qui ordonne, et c'est lui que l'outbox sequence.
     */
    public static StockReserved causedBy(EventEnvelope cause,
                                         String orderId,
                                         String sku,
                                         int quantity) {
        return new StockReserved(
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
