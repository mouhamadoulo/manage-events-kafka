package com.formation.eda.events.order;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;

/**
 * La saga a abouti : la commande est payee, servie et expediee.
 *
 * <p><b>C'est le seul evenement de la saga qui annonce un ETAT et non une action.</b> Les autres
 * disent ce qu'un service vient de faire — autoriser, reserver, expedier. Celui-ci dit qu'il n'y a
 * plus rien a attendre, et c'est pourquoi {@code order-service} est seul a pouvoir l'ecrire : lui
 * seul connait le nombre de reponses attendues, donc lui seul sait que la derniere est arrivee
 * ({@code docs/saga-commande.md} §2).
 *
 * <p><b>Il ne porte pas le numero de suivi.</b> Celui-ci appartient au domaine de l'expedition et
 * circule deja dans {@code ShipmentCreated}, que {@code notification-service} consomme aussi. Le
 * recopier ici creerait deux representations du meme fait, qui finiraient par diverger — meme
 * raisonnement que l'absence d'etat {@code REFUNDING} dans la commande. Le {@code shipmentId}
 * suffit a rapprocher les deux.
 *
 * <p>Aucun service ne reagit a cet evenement en modifiant un etat : il est terminal, et seul
 * {@code notification-service} le lit, pour prevenir le client.
 *
 * @param shipmentId l'expedition qui a clos la saga. Clef de rapprochement avec
 *                   {@code ShipmentCreated}, pas une donnee du domaine de la commande.
 */
public record OrderCompleted(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        String shipmentId) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "OrderCompleted";

    public OrderCompleted {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(shipmentId, "shipmentId");
    }

    /**
     * @param cause l'enveloppe du {@code ShipmentCreated} qui a fait passer la commande a
     *              {@code COMPLETED}. La causalite est ici <b>exacte</b>, contrairement a celle de
     *              {@code ShipmentCreated} : un seul evenement declenche cette transition.
     */
    public static OrderCompleted causedBy(EventEnvelope cause,
                                          String orderId,
                                          String customerId,
                                          String shipmentId) {
        return new OrderCompleted(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                customerId,
                shipmentId);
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
