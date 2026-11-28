package com.formation.eda.kafka.outbox;

import java.util.OptionalLong;

/**
 * Tout le SQL de l'outbox, et rien d'autre.
 *
 * <p>WHY une interface plutot que la classe JDBC directement : les tests de l'ecriture et du
 * publisher n'ont pas besoin d'une base pour verifier la logique de sequence et d'ordre. Ce qui
 * exige une vraie base — le {@code jsonb}, la contrainte d'unicite, {@code SKIP LOCKED}, le
 * verrou consultatif — est verifie par les {@code *IT}.
 *
 * <p>WHY tout le SQL ici : il n'y a qu'un fichier a lire pour auditer les requetes. La tache 5
 * y ajoute celles du publisher plutot que de les disperser.
 */
public interface OutboxRepository {

    /**
     * Prochaine sequence pour cet agregat, a appeler <b>dans la transaction metier</b>.
     *
     * <p>Deux transactions concurrentes sur le meme agregat peuvent obtenir la meme valeur :
     * c'est la contrainte d'unicite {@code (aggregate_id, aggregate_sequence)} qui arbitre, et
     * l'une des deux rejoue. C'est voulu — un verrou prealable serialiserait toutes les
     * ecritures d'un agregat pour un cas rare.
     */
    long nextSequenceFor(String aggregateId);

    /** @return l'{@code id} attribue a la ligne. */
    long insert(OutboxRecord record);

    /**
     * Derniere sequence publiee pour cet agregat, ou vide si rien ne l'a jamais ete.
     *
     * <p>WHY cette information vient de {@code outbox_progress} et non d'un
     * {@code max(aggregate_sequence) where published_at is not null} : la purge efface
     * precisement les lignes publiees. Apres la premiere purge, le publisher attendrait une
     * sequence qu'il ne verrait plus jamais, et l'agregat se bloquerait <b>en silence</b>.
     */
    OptionalLong lastPublishedSequence(String aggregateId);
}
