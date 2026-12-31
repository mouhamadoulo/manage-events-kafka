package com.formation.eda.kafka.outbox;

import org.slf4j.MDC;
import com.formation.eda.kafka.observability.LogSafe;
import com.formation.eda.kafka.observability.CorrelationIdRecordInterceptor;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventTypeRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.util.Optional;

/**
 * Publie une ligne d'outbox dans sa <b>propre</b> transaction.
 *
 * <p>Tout ce qui se passe entre le début et la fin de cette méthode est atomique côté Postgres :
 * le verrou de la ligne, la publication, le marquage et l'avancée de la borne de contiguïté.
 * Soit la ligne est publiée <b>et</b> marquée, soit rien n'a bougé et le tour suivant réessaie.
 *
 * <p><b>WHY la méthode est publique.</b> Spring ignore {@code @Transactional} <b>en silence</b>
 * sur une méthode non publique ({@code publicMethodsOnly} vaut {@code true} dans le
 * constructeur par défaut d'{@code AnnotationTransactionAttributeSource}). En portée paquet,
 * cette classe publierait sans verrou ni atomicité, et rien ne le signalerait.
 *
 * <p><b>WHY c'est une classe à part et non une méthode d'{@code OutboxPublisher}.</b> Une
 * auto-invocation ({@code this.publishOne(...)}) contourne le proxy Spring : la transaction
 * n'existerait pas, toujours sans signal. Le découpage en deux beans rend l'appel inter-proxy
 * obligatoire.
 *
 * <p><b>Ce que cette transaction ne cache pas.</b> Elle reste ouverte pendant l'appel réseau à
 * Kafka et pendant la résolution du schéma. L'outbox sort le broker et le registre du chemin
 * critique de la <b>transaction métier</b>, pas du système : ici, ils sont dans le chemin
 * critique, et c'est pourquoi le publisher a son propre producteur aux horloges courtes (cf.
 * {@code OutboxConfiguration}) et un {@code timeout} sur la transaction.
 */
public class TransactionalOutboxRowPublisher implements OutboxRowPublisher {

    private static final Logger log = LoggerFactory.getLogger(TransactionalOutboxRowPublisher.class);

    private final OutboxRepository repository;
    private final EventPublisher eventPublisher;
    private final EventTypeRegistry types;
    private final ObjectMapper objectMapper;
    private final TracePropagation tracePropagation;

    public TransactionalOutboxRowPublisher(OutboxRepository repository,
                                           EventPublisher eventPublisher,
                                           EventTypeRegistry types,
                                           ObjectMapper objectMapper,
                                           TracePropagation tracePropagation) {
        this.repository = repository;
        this.eventPublisher = eventPublisher;
        this.types = types;
        this.objectMapper = objectMapper;
        this.tracePropagation = tracePropagation;
    }

    @Override
    @Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 10)
    public void publishOne(OutboxRecord candidate) {
        // Une seule instance publie. SKIP LOCKED empeche le doublon mais PAS le desordre :
        // l'instance B sauterait les lignes verrouillees par A et publierait donc des
        // sequences posterieures avant elles.
        if (!repository.tryAcquirePublisherLock()) {
            throw new PublisherBusyException();
        }

        // Relire sous verrou : entre la liste des candidats et maintenant, la ligne peut avoir
        // ete publiee, mise en quarantaine, ou prise par une autre instance.
        Optional<OutboxRecord> locked = repository.lockForPublication(candidate.id());
        if (locked.isEmpty()) {
            log.debug("ligne {} deja traitee ou verrouillee ailleurs, ignoree", candidate.id());
            return;
        }
        OutboxRecord row = locked.get();

        Class<? extends DomainEvent> type = types.classFor(row.eventType())
                .orElseThrow(() -> new UnknownEventTypeException(row.eventType()));

        // La serialisation au format Confluent a lieu ICI, pas a l'ecriture : la transaction
        // metier ne doit dependre que de sa base.
        DomainEvent event = objectMapper.readValue(row.payload(), type);
        // Le contexte vient de la LIGNE et non du thread : celui-ci est un thread de
        // @Scheduled, ou aucun span du cas d'usage n'est actif. Cf. TracePropagation.
        //
        // Et le correlationId vient de la MEME ligne, pour la meme raison (P11-T5). Sans lui, la
        // publication serait le seul moment de la vie d'un evenement a ne porter que l'identifiant
        // d'EXECUTION : mesure avant correction, 40 lignes avec un traceId et sans correlationId,
        // toutes sur le thread `outbox-N` — dont les cinq lignes « publie <Type> eventId=... »,
        // c'est-a-dire exactement celles qu'on cherche en se demandant si l'evenement est parti.
        MDC.put(CorrelationIdRecordInterceptor.MDC_KEY, LogSafe.oneLine(row.correlationId()));
        try {
            tracePropagation.publishWithin(row.traceparent(),
                    () -> eventPublisher.publish(row.topic(), event));
        } finally {
            // Inconditionnel : ce thread publie des milliers de lignes d'outbox a la suite, donc
            // ne pas nettoyer laisserait le correlationId de la PRECEDENTE sur les lignes de la
            // suivante — un journal faux, et faux de facon plausible.
            MDC.remove(CorrelationIdRecordInterceptor.MDC_KEY);
        }

        repository.markPublished(row.id(), row.aggregateId(), row.aggregateSequence());
    }

    /** Une autre instance publie déjà. Sans effet métier : le tour suivant réessaiera. */
    public static class PublisherBusyException extends RuntimeException {
        public PublisherBusyException() {
            super("une autre instance detient le verrou du publisher");
        }
    }

    /** Type inconnu de ce déploiement : la ligne ne pourra pas être publiée telle quelle. */
    public static class UnknownEventTypeException extends RuntimeException {
        public UnknownEventTypeException(String eventType) {
            super("event_type inconnu de ce deploiement : " + eventType);
        }
    }
}
