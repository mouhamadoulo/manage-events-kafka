package com.formation.eda.kafka.outbox;

import java.util.List;
import java.util.Optional;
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

    /**
     * Lignes a publier : non publiees, non en quarantaine, et dont l'agregat n'a aucune ligne
     * en quarantaine — publier les lignes suivantes d'un agregat bloque casserait son ordre.
     *
     * <p>Triees par {@code (aggregate_id, aggregate_sequence)}. WHY pas par {@code id} : un
     * {@code bigserial} est attribue a l'{@code INSERT}, pas au {@code COMMIT}, donc il ne
     * donne pas l'ordre d'ecriture. C'est la sequence qui le donne.
     *
     * <p>La contiguite, elle, n'est PAS decidee ici : la requete rend tout ce qui est en
     * attente, et {@link OutboxPublisher} ne retient que la tete contigue de chaque agregat.
     * Ce choix rend l'ordre testable sans base.
     */
    List<OutboxRecord> pendingCandidates(int limit);

    /**
     * Verrouille une ligne pour publication, ou rend vide si une autre instance la tient deja.
     *
     * <p>{@code for update skip locked} : deux instances du service ne publient jamais la meme
     * ligne. A appeler <b>dans</b> une transaction, sinon le verrou est relache aussitot.
     */
    default Optional<OutboxRecord> lockForPublication(long id) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * Marque la ligne publiee et avance la borne de contiguite de son agregat, dans la
     * <b>meme</b> transaction.
     *
     * <p>Les deux ecritures doivent etre atomiques : marquer sans avancer la borne ferait
     * republier la ligne au tour suivant, avancer sans marquer la ferait sauter.
     */
    default void markPublished(long id, String aggregateId, long aggregateSequence) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * Prend le verrou consultatif du publisher, ou rend {@code false} si une autre instance le
     * tient.
     *
     * <p>WHY un verrou <b>transactionnel</b> ({@code pg_try_advisory_xact_lock}) et non de
     * session : un verrou de session survit au retour de la connexion dans le pool Hikari. Un
     * publisher qui leve laisserait alors l'outbox bloquee <b>definitivement</b>, et aucun
     * redemarrage de l'application ne la debloquerait tant que la connexion vit. Le verrou
     * transactionnel est relache au commit comme au rollback.
     *
     * <p>WHY un verrou en plus de {@code SKIP LOCKED} : {@code SKIP LOCKED} empeche le doublon
     * mais pas le desordre — l'instance B saute les lignes verrouillees par A et publie donc
     * des sequences posterieures avant elles. Une seule instance doit publier.
     */
    default boolean tryAcquirePublisherLock() {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /** Incremente {@code attempts} et ecrit {@code last_error}. La ligne reste retentable. */
    /**
     * Enregistre un echec et, pour un echec transitoire, repousse la prochaine tentative.
     *
     * @param nextAttemptAt echeance avant laquelle la ligne n'est plus candidate ;
     *                      {@code null} signifie « des que possible », donc des le prochain
     *                      tour de polling — c'est le cas d'un echec DEFINITIF, qui doit
     *                      atteindre max-attempts vite pour etre signale vite.
     */
    default void recordFailure(long id, String cause, java.time.Instant nextAttemptAt) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * Pose {@code quarantined_at} : la ligne n'est plus retentee, et son agregat entier est mis
     * de cote par {@link #pendingCandidates(int)}.
     */
    default void quarantine(long id, String cause) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /** @return le nombre de lignes publiees supprimees. */
    default int purgePublishedBefore(java.time.Instant threshold, int limit) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * Age de la plus vieille ligne en attente, en secondes, ou 0 si la file est vide.
     *
     * <p>WHY l'age et non le nombre comme indicateur : 10 000 lignes qui defilent en une
     * seconde vont bien ; une seule ligne bloquee depuis dix minutes est une panne. Le nombre ne
     * distingue pas les deux.
     */
    default double oldestPendingAgeSeconds() {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    default long pendingCount() {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    default long quarantinedCount() {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * L'etat d'une ligne, payload exclu : de quoi DECIDER, pas de quoi publier.
     *
     * <p>Rend {@code empty} si la ligne n'existe pas. Ne filtre ni sur la quarantaine ni sur la
     * publication — c'est l'appelant qui doit pouvoir distinguer « introuvable » de « pas en
     * quarantaine », et une requete qui filtrerait deja confondrait les deux.
     */
    default Optional<OutboxRowState> rowState(long id) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /** Les lignes en quarantaine, les plus anciennement condamnees d'abord. */
    default List<OutboxRowState> quarantinedRows(int limit) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }

    /**
     * Remet une ligne condamnee en attente : leve {@code quarantined_at}, remet le compteur de
     * tentatives a zero et efface {@code last_error}.
     *
     * <p>WHY remettre {@code attempts} a zero : le budget de tentatives mesure une <b>duree de
     * panne</b> (P11-T7). Le laisser a son plafond ferait re-condamner la ligne au premier
     * echec, y compris transitoire — la reprise n'aurait alors servi qu'a un seul essai.
     *
     * <p>WHY effacer {@code last_error} : la ligne redevient en attente, et une ligne en attente
     * qui porte une erreur ne se lit pas. La cause n'est pas perdue pour autant, le service de
     * reprise la journalisant et la rendant dans son rapport.
     *
     * @return {@code false} si la ligne n'etait plus condamnee ou avait ete publiee entre-temps.
     */
    default boolean requeue(long id) {
        throw new UnsupportedOperationException("implemente par JdbcOutboxRepository");
    }
}
