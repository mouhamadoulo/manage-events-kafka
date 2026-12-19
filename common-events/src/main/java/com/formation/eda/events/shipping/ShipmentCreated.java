package com.formation.eda.events.shipping;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * Une expedition a ete creee pour une commande dont TOUTES les lignes sont reservees.
 *
 * <p><b>Un seul evenement par commande, apres n reponses de stock.</b> C'est le premier evenement
 * de la saga qui nait d'un <b>comptage</b> et non d'un fait unique : une commande de 3 articles
 * produit 3 {@code StockReserved} sur jusqu'a 3 partitions differentes, dans un ordre quelconque
 * ({@code docs/saga-commande.md} §6.2). L'expedition n'existe qu'une fois le dernier article
 * reserve.
 *
 * <p><b>L'agregat redevient la commande.</b> On expedie une commande, pas un article : la cle de
 * partition est l'{@code orderId}, et l'ordre des evenements d'une meme expedition est donc
 * garanti. C'est l'inverse de {@code StockReserved}, et c'est voulu — la cle suit l'agregat dont
 * l'evenement parle, jamais la commodite du consommateur.
 *
 * @param shipmentId identifiant de l'expedition chez le transporteur. Stable pour une commande :
 *                   c'est lui qui rend la creation rejouable sans creer deux expeditions.
 */
public record ShipmentCreated(
        EventEnvelope envelope,
        String orderId,
        String shipmentId,
        String carrier,
        String trackingNumber) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "ShipmentCreated";

    public ShipmentCreated {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(shipmentId, "shipmentId");
        requireText(carrier, "carrier");
        requireText(trackingNumber, "trackingNumber");
    }

    /**
     * @param cause l'enveloppe du <b>dernier</b> {@code StockReserved} recu, celui qui a complete
     *              la commande. Le choix est arbitraire mais doit etre explicite : la causalite
     *              reelle est « les n reservations », et une enveloppe ne porte qu'un
     *              {@code causationId}. Le {@code correlationId}, lui, est le meme pour les n.
     */
    public static ShipmentCreated causedBy(EventEnvelope cause,
                                           String orderId,
                                           String shipmentId,
                                           String carrier,
                                           String trackingNumber) {
        return new ShipmentCreated(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                shipmentId,
                carrier,
                trackingNumber);
    }

    @Override
    public String partitionKey() {
        return orderId;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " ne peut pas etre vide");
        }
    }
}
