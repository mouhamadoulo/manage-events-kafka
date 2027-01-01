package com.formation.eda.kafka.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;

/**
 * Ce qui arrive à une ligne qui échoue, et à celle qui n'y arrivera jamais.
 *
 * <p>Sans ce mécanisme, une seule ligne impossible à publier arrête son agrégat <b>pour
 * toujours</b> sans laisser de trace de la cause. Les cas sont réels ici : payload refusé par
 * {@code json.fail.invalid.schema=true}, {@code event_type} absent du registre (déploiement
 * plus ancien, ou v2 de la phase 8), sujet non enregistré au Schema Registry
 * ({@code auto.register.schemas=false}, et le piège {@code TopicRecordNameStrategy}).
 *
 * <p><b>Sortir de quarantaine est une opération humaine</b> : corriger la cause, puis remettre
 * {@code quarantined_at} et {@code attempts} à zéro. Un endpoint de reprise serait l'équivalent
 * du rejeu DLT de la phase 4 ; il n'est pas dans le périmètre de cette phase.
 *
 * <p><b>WHY la quarantaine met tout l'agrégat de côté</b> (c'est la requête de candidats qui
 * l'applique) : publier les lignes suivantes du même agrégat casserait son ordre, c'est-à-dire
 * la garantie que toute la phase construit. Un agrégat en quarantaine est un agrégat arrêté,
 * et c'est le prix assumé de l'ordre.
 */
public class OutboxQuarantine {

    /**
     * Longueur maximale de {@code last_error}.
     *
     * <p>WHY tronquer : une trace Kafka complète fait des dizaines de milliers de caractères.
     * Sans borne, l'écriture de l'erreur échoue elle-même — la trace est perdue, et la ligne
     * reboucle sans jamais atteindre {@code maxAttempts}.
     */
    public static final int MAX_ERROR_LENGTH = 2_000;

    private static final Logger log = LoggerFactory.getLogger(OutboxQuarantine.class);

    private final OutboxRepository repository;
    private final OutboxProperties properties;

    public OutboxQuarantine(OutboxRepository repository, OutboxProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    /**
     * Enregistre un échec de publication, et met la ligne en quarantaine si c'est devenu
     * inutile de réessayer.
     *
     * <p><b>WHY {@code REQUIRES_NEW}</b> : cette méthode est appelée après l'échec de la
     * transaction de publication. Dans la même transaction, l'écriture de la trace serait
     * annulée avec elle — {@code attempts} n'augmenterait jamais, et la ligne rebouclerait
     * pour toujours sans jamais atteindre le seuil. C'est le même raisonnement que pour
     * {@code RecordInterceptor.failure()} en phase 4 : la trace d'un échec doit survivre à
     * l'échec.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordFailure(OutboxRecord row, Throwable cause) {
        Throwable root = rootOf(cause);

        // Une autre instance publie : rien n'a echoue. Compter cela comme un echec enverrait
        // des lignes parfaitement saines en quarantaine.
        if (root instanceof TransactionalOutboxRowPublisher.PublisherBusyException) {
            return;
        }

        String message = truncate(root.getClass().getSimpleName() + " : " + root.getMessage());

        // Reessayer un type inconnu n'a aucun sens : le deploiement courant ne saura pas
        // davantage le construire dans 500 ms. Attendre maxAttempts ne retarderait que le
        // signalement.
        if (root instanceof TransactionalOutboxRowPublisher.UnknownEventTypeException) {
            log.error("ligne {} en quarantaine immediate, agregat {} arrete : {}",
                    row.id(), row.aggregateId(), message);
            repository.quarantine(row.id(), message);
            return;
        }

        int attempts = row.attempts() + 1;

        // WHY la nature de l'echec AVANT le budget de tentatives : face a une panne
        // d'infrastructure, le budget ne mesure pas une malformation, il mesure une duree de
        // panne. Mesure P11-T7 : dix tours a 2,5 s, donc 22,7 s de broker coupe suffisaient a
        // mettre en quarantaine un OrderPlaced accepte en 202 — et a bloquer derriere lui
        // l'OrderCancelled que le balayage d'expiration ecrivait ensuite.
        if (OutboxRetryPolicy.isTransient(cause)) {
            Duration report = OutboxRetryPolicy.backoff(attempts, properties.retryBackoff(),
                    properties.retryBackoffMax(), properties.retryJitter().toMillis());
            // WARN et non ERROR : le systeme reessaiera, et c'est la distinction que ce depot
            // tient partout ailleurs (cf. les etages de retry). Le compteur est journalise sans
            // le seuil, justement parce qu'il n'y en a plus pour ce chemin.
            log.warn("echec TRANSITOIRE de la ligne {} (tentative {}), nouvelle tentative dans"
                            + " {} ms : {}", row.id(), attempts, report.toMillis(), message);
            repository.recordFailure(row.id(), message, Instant.now().plus(report));
            return;
        }

        if (attempts >= maxAttempts()) {
            log.error("ligne {} en quarantaine apres {} tentatives, agregat {} arrete : {}",
                    row.id(), attempts, row.aggregateId(), message);
            repository.quarantine(row.id(), message);
            return;
        }

        // Pas de report ici : un echec definitif doit atteindre max-attempts VITE, pour etre
        // signale vite. Le reporter ne ferait que retarder le signalement.
        log.warn("echec de publication de la ligne {} ({}/{}) : {}",
                row.id(), attempts, maxAttempts(), message);
        repository.recordFailure(row.id(), message, null);
    
    }

    /**
     * Met de cote une ligne dont la sequence est retombee SOUS la marque de progres de son
     * agregat.
     *
     * <p>WHY une entree a part plutot que {@link #recordFailure} : il n'y a pas d'echec, et donc
     * pas d'exception a fabriquer. Il n'y a pas non plus de tentative a compter — le budget de
     * tentatives mesure une duree de panne (P11-T7), et celle-ci n'en est pas une. La ligne est
     * condamnee du premier coup, parce qu'aucune ecriture future ne peut la rendre publiable.
     *
     * <p><b>WHY {@code REQUIRES_NEW}</b> : meme raisonnement que pour {@link #recordFailure} —
     * la mise de cote doit survivre a la transaction de l'appelant, sinon elle serait annulee
     * avec elle et le blocage redeviendrait invisible au tour suivant.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void sequenceFellBehind(OutboxRecord row, long expectedSequence) {
        repository.quarantine(row.id(), ("sequence %d retombee sous la marque de progres de %s "
                + "(attendue : %d) — aucune ecriture future ne peut la rendre publiable")
                .formatted(row.aggregateSequence(), row.aggregateId(), expectedSequence));
    }


    /** La racine, pas l'enveloppe : une pile d'enveloppes ne dit rien à un opérateur. */
    private int maxAttempts() {
        return properties.maxAttempts();
    }

    private static Throwable rootOf(Throwable cause) {
        Throwable current = cause;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static String truncate(String message) {
        if (message == null) {
            return "(sans message)";
        }
        return message.length() <= MAX_ERROR_LENGTH
                ? message
                : message.substring(0, MAX_ERROR_LENGTH - 3) + "...";
    }
}
