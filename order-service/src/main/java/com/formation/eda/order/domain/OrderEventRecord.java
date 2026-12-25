package com.formation.eda.order.domain;

import java.time.Instant;
import java.util.UUID;

/**
 * Un evenement tel qu'il est <b>range</b> dans l'event store : son rang dans l'histoire de
 * l'agregat, son type, et son payload encore serialise.
 *
 * <p><b>WHY le payload reste une chaine ici.</b> L'event store ne sait pas, et ne doit pas savoir,
 * quelles classes d'evenements existent. Deserialiser au chargement obligerait le store a
 * connaitre le catalogue des types, donc a changer chaque fois qu'un evenement est ajoute — et
 * surtout cela rendrait impossible de relire une histoire ecrite par une version anterieure du
 * code, qui est precisement ce que P8-T8 (upcasting) devra faire. Le repli en agregat (P8-T2) est
 * une couche au-dessus.
 *
 * <p>Ce n'est donc pas un evenement de domaine : c'est une <b>ligne d'histoire</b>. Les evenements
 * du contrat vivent dans {@code common-events} et n'ont pas de numero de sequence.
 *
 * @param aggregateId la commande dont c'est l'histoire
 * @param sequence    le rang dans cette histoire, a partir de 1, contigu et local a l'agregat
 * @param eventType   quoi construire a la relecture ; le payload seul ne le dit pas
 * @param eventId     l'identite de l'evenement, la meme que celle publiee dans Kafka
 * @param occurredAt  quand le fait a eu lieu — <b>pas</b> quand il a ete range
 * @param payload     le contrat serialise, tel qu'il doit ressortir
 */
public record OrderEventRecord(
        String aggregateId,
        long sequence,
        String eventType,
        UUID eventId,
        Instant occurredAt,
        String payload) {

    public OrderEventRecord {
        if (aggregateId == null || aggregateId.isBlank()) {
            throw new IllegalArgumentException("aggregateId est obligatoire");
        }
        // La sequence commence a 1, et non a 0, pour que « lastSequence + 1 » soit la prochaine a
        // ecrire sans cas particulier pour un agregat neuf, dont lastSequence vaut 0.
        if (sequence < 1) {
            throw new IllegalArgumentException("sequence commence a 1 (recu " + sequence + ")");
        }
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType est obligatoire");
        }
        if (eventId == null) {
            throw new IllegalArgumentException("eventId est obligatoire");
        }
        if (occurredAt == null) {
            throw new IllegalArgumentException("occurredAt est obligatoire");
        }
        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("payload est obligatoire");
        }
    }
}
