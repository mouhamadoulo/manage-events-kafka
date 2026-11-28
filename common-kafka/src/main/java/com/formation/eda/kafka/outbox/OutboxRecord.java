package com.formation.eda.kafka.outbox;

import java.util.UUID;

/**
 * Une ligne d'outbox, telle qu'elle est ecrite puis relue.
 *
 * <p>Un record et non une entite JPA : l'outbox n'a pas de cycle de vie d'entite, pas de
 * relation, et elle est relue par un {@code select ... for update}. En faire une entite
 * ajouterait un contexte de persistance a vider pour rien et masquerait le type {@code jsonb}
 * du payload.
 *
 * @param id                cle technique. <b>Pas</b> l'ordre de publication : un
 *                          {@code bigserial} est attribue a l'{@code INSERT}, pas au
 *                          {@code COMMIT}.
 * @param aggregateSequence l'ordre de publication, contigu par agregat. C'est cette colonne
 *                          que le publisher suit.
 * @param payload           l'evenement en JSON. Serialise au moment de la PUBLICATION, pas de
 *                          l'ecriture : la transaction metier ne doit dependre que de sa base,
 *                          ni du broker ni du Schema Registry.
 * @param attempts          nombre d'echecs de publication deja enregistres.
 */
public record OutboxRecord(
        long id,
        String aggregateId,
        long aggregateSequence,
        String eventType,
        UUID eventId,
        String correlationId,
        String partitionKey,
        String topic,
        String payload,
        int attempts) {
}
