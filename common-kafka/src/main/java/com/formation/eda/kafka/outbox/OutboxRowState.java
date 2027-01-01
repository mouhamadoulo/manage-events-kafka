package com.formation.eda.kafka.outbox;

import java.time.Instant;

/**
 * L'état d'une ligne d'outbox, tel qu'un opérateur a besoin de le lire.
 *
 * <p>WHY un record à part de {@link OutboxRecord} : celui-ci porte le <b>payload</b>, le
 * {@code correlationId} et le {@code traceparent}, c'est-à-dire ce qu'il faut pour
 * <b>publier</b>. Ici il faut de quoi <b>décider</b> — la cause de la condamnation et les deux
 * dates —, et surtout pas le payload : cette vue part dans une réponse HTTP, et le payload d'un
 * événement métier porte un client, des articles et un montant.
 *
 * <p>Aucun accesseur dérivé {@code is}/{@code get} ici, à dessein : sur un record, une telle
 * méthode devient une propriété Jackson et ajoute un champ fantôme à la réponse (cf.
 * CLAUDE.md §5). Les prédicats vivent dans {@link OutboxRequeueService}.
 */
public record OutboxRowState(
        long id,
        String aggregateId,
        long aggregateSequence,
        String eventType,
        int attempts,
        String lastError,
        Instant quarantinedAt,
        Instant publishedAt) {
}
