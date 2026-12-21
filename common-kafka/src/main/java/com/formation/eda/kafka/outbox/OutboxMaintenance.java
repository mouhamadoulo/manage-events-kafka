package com.formation.eda.kafka.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;

/**
 * Purges et métriques de l'outbox.
 *
 * <p>Une ligne publiée et jamais purgée est une fuite lente, invisible jusqu'au jour où elle ne
 * l'est plus. Et une file qui n'est pas mesurée ne se voit qu'une fois les consumers en retard.
 *
 * <p>La purge de {@code processed_event} n'est pas ici, bien que le plan l'y ait prévue : cette
 * table appartient au registre d'idempotence de la phase 4, pas à l'outbox. Elle est portée par
 * {@code ProcessedEventStore.purgeBefore} et câblée par les services qui ont ce registre, avec
 * ou sans outbox.
 */
public class OutboxMaintenance {

    /**
     * Lots de purge bornés.
     *
     * <p>WHY une borne : la purge tourne sur le <b>même</b> thread que le polling (un seul
     * {@code outboxScheduler}), donc un {@code delete} qui prend trente secondes retarde la
     * publication d'autant. Mieux vaut plusieurs petits passages.
     */
    static final int PURGE_BATCH = 1_000;

    private static final Logger log = LoggerFactory.getLogger(OutboxMaintenance.class);

    private final OutboxRepository repository;
    private final OutboxProperties properties;
    private final Clock clock;

    public OutboxMaintenance(OutboxRepository repository, OutboxProperties properties, Clock clock) {
        this.repository = repository;
        this.properties = properties;
        this.clock = clock;
    }

    /**
     * Supprime les lignes publiées plus anciennes que la rétention.
     *
     * <p>WHY garder sept jours plutôt que supprimer dès la publication : une ligne publiée est
     * la seule preuve <b>locale</b> de ce qui est parti, et c'est ce qu'on regarde quand un
     * consumer prétend n'avoir rien reçu. Son payload et son {@code event_id} permettent de
     * répondre sans dépendre de la rétention du topic.
     */
    @Transactional
    public int purgePublished() {
        Instant threshold = clock.instant().minus(properties.retention());
        int deleted = repository.purgePublishedBefore(threshold, PURGE_BATCH);
        if (deleted > 0) {
            log.info("purge outbox : {} ligne(s) publiee(s) avant {} supprimee(s)", deleted, threshold);
        }
        return deleted;
    }

    /**
     * Enregistre les trois gauges.
     *
     * <p><b>WHY la surcharge {@code Gauge.builder(name, Supplier<Number>)} et non
     * {@code Gauge.builder(name, obj, ToDoubleFunction)}</b>, contrairement à ce que le plan de
     * cette phase annonçait : la seconde construit un {@code DefaultGauge}, dont le champ est un
     * {@code WeakReference<T>} ({@code javap -p} le montre). Si l'objet mesuré n'est retenu que
     * par le registre de métriques, il est collecté et la gauge remonte {@code NaN} <b>sans un
     * mot</b>. La surcharge {@code Supplier} enveloppe la lambda dans un
     * {@code StrongReferenceGaugeFunction} : la référence est forte, donc la métrique survit à
     * un GC. {@code .strongReference(true)} le redit explicitement, pour qu'une relecture n'ait
     * pas à connaître la différence entre les deux surcharges.
     * {@code theGaugeKeepsReportingAfterGarbageCollection} le prouve.
     *
     * <p>En production, cette classe est un bean singleton, donc retenue de toute façon. Le
     * choix compte quand même : une gauge qui dépend du graphe de références pour continuer à
     * exister est une métrique dont la panne est invisible, et c'est exactement ce que la
     * métrique d'âge est censée détecter.
     *
     * <p>Les gauges sont évaluées sur le thread de scrape, hors transaction — donc trois
     * requêtes par scrape, et aucune pendant la publication. Avant la phase 11, personne ne
     * scrape : « on sait dire à tout instant » signifie
     * « {@code GET /actuator/metrics/...} le dit », pas « une alerte le dira ».
     */
    public void registerMetrics(MeterRegistry registry) {
        // WHY une variable locale et non `repository` directement : une lambda qui lit un CHAMP
        // capture `this`, pas le champ. Les trois gauges epingleraient alors cette instance
        // dans le registre de metriques pour la duree de vie de l'application. En passant par
        // une locale, elles ne retiennent que ce qu'elles lisent vraiment — et le test de GC
        // peut verifier qu'elles survivent a l'objet qui les a enregistrees.
        OutboxRepository metered = this.repository;

        Gauge.builder("eda.outbox.oldest.unpublished.age.seconds",
                        () -> metered.oldestPendingAgeSeconds())
                .description("age de la plus vieille ligne non publiee ; une seule ligne bloquee "
                        + "depuis dix minutes est une panne, dix mille lignes qui defilent ne le sont pas")
                .baseUnit("seconds")
                .strongReference(true)
                .register(registry);

        Gauge.builder("eda.outbox.pending", () -> metered.pendingCount())
                .description("lignes en attente de publication")
                .strongReference(true)
                .register(registry);

        Gauge.builder("eda.outbox.quarantined", () -> metered.quarantinedCount())
                .description("lignes mises de cote apres echecs repetes ; chacune arrete son agregat")
                .strongReference(true)
                .register(registry);
    }
}
