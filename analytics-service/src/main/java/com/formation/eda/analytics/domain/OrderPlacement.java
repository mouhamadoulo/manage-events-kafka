package com.formation.eda.analytics.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Une commande reduite a ce que la detection de rafale a besoin de savoir.
 *
 * <p><b>Pourquoi ne pas re-cler l'evenement entier.</b> Le re-clage par client impose un topic
 * de repartition, et y faire passer un {@code OrderPlaced} complet obligerait a le serialiser
 * au format Confluent — donc a enregistrer un schema pour un topic <b>interne</b>, ou a laisser
 * {@code auto.register.schemas} deriver ce schema d'une classe, ce que ce depot s'interdit
 * (CLAUDE.md §5). Un agregat interne avec son serde JSON evite les deux.
 *
 * <p>Au passage la repartition transporte deux champs au lieu de la commande entiere, lignes et
 * montants compris : la detection n'en a aucun usage.
 *
 * @param occurredAt instant du fait, repris de l'enveloppe. Necessaire ici parce que
 *                   l'{@code Aggregator} de Kafka Streams ne recoit <b>pas</b> l'horodatage du
 *                   record : sans ce champ, la rafale ne pourrait pas borner ses propres
 *                   instants.
 */
public record OrderPlacement(String orderId, Instant occurredAt) {

    public OrderPlacement {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("orderId ne peut pas etre vide");
        }
        Objects.requireNonNull(occurredAt, "occurredAt");
    }
}
