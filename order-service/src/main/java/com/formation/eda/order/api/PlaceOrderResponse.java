package com.formation.eda.order.api;

import com.formation.eda.order.application.PlaceOrderService.PlacedOrder;

import java.util.UUID;

/**
 * Reponse de {@code POST /orders}.
 *
 * <p>Le statut est {@code ACCEPTED}, pas {@code CONFIRMED} : au retour de l'appel, la commande
 * est durable et son evenement <b>sera</b> publie. Le paiement, le stock et l'expedition n'ont
 * pas encore ete decides. C'est la contrepartie directe du decouplage : l'API ne peut pas
 * promettre ce qu'elle ne controle plus.
 *
 * <p><b>WHY {@code partition} et {@code offset} ont disparu en phase 5.</b> Ils etaient la pour
 * l'experience P1-T4, afin d'observer la repartition des cles sans ouvrir Kafka UI — une
 * commodite de laboratoire, deja signalee comme n'ayant « rien a faire dans une vraie API ».
 * Depuis l'outbox, ils ne sont plus seulement de mauvais goat : ils n'<b>existent pas</b> au
 * moment de la reponse. L'evenement est ecrit en base et n'est pas encore parti. Les inventer
 * serait mentir sur ce que l'API controle. L'experience P1-T4 lit desormais la repartition
 * depuis Kafka, ce qui est de toute facon plus honnete pour observer des partitions.
 *
 * <p>{@code outboxSequence} remplace utilement l'offset pour un operateur : c'est le rang de
 * l'evenement <b>dans son agregat</b>, et c'est lui qui determine l'ordre de publication.
 */
public record PlaceOrderResponse(
        String orderId,
        String status,
        UUID eventId,
        long outboxSequence) {

    public static PlaceOrderResponse from(PlacedOrder placed) {
        return new PlaceOrderResponse(
                placed.orderId(),
                "ACCEPTED",
                placed.eventId(),
                placed.outboxSequence());
    }
}
