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
 * @param correlationId     l'affaire, denormalisee depuis l'enveloppe du payload pour qu'un
 *                          diagnostic interroge l'outbox sans ouvrir le {@code jsonb}. Aucune
 *                          decision n'en depend : le publisher pose le header a partir de
 *                          l'enveloppe du payload desserialise, pas a partir de cette colonne.
 *                          WHY il n'y a pas de {@code causationId} a cote (P6-T8) : la colonne
 *                          ne servirait qu'a regrouper, et c'est le correlationId qui regroupe
 *                          — le causationId ORDONNE a l'interieur d'un groupe, ce que
 *                          {@code aggregate_sequence} fait deja ici, mieux et par agregat. Le
 *                          header, lui, est bien pose : il vient du payload.
 * @param attempts          nombre d'echecs de publication deja enregistres.
 * @param traceparent       le contexte de trace W3C capture a l'ECRITURE, ou {@code null}.
 *                          <b>Pas</b> une donnee metier : la publication a lieu plus tard, dans
 *                          un thread de {@code @Scheduled} ou plus aucun span n'est actif, donc
 *                          sans cette colonne le span de publication n'aurait aucun parent et la
 *                          saga se lirait comme cinq traces distinctes au lieu d'une. Nul quand
 *                          la ligne precede P11-T4, ou quand l'echantillonnage a ecarte la trace
 *                          — cas normaux, d'ou l'absence de {@code not null} : inventer une
 *                          valeur fabriquerait une trace qui n'a jamais existe.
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
        int attempts,
        String traceparent) {
}
