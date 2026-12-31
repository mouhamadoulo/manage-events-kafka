package com.formation.eda.kafka.outbox;

import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.events.DomainEvent;
import tools.jackson.databind.ObjectMapper;

/**
 * Ecrit un evenement dans l'outbox, <b>dans la transaction de l'appelant</b>.
 *
 * <p>C'est le cœur du pattern, et tout tient dans cette phrase : il n'y a <b>aucune</b>
 * transaction ici. Ce writer ne commite rien, ne cree rien, ne retente rien. Il ajoute une
 * ligne a la transaction que le cas d'usage a deja ouverte pour ecrire son etat. Les deux
 * ecritures tombent ou tiennent ensemble, parce qu'elles sont la meme transaction Postgres.
 *
 * <p>WHY la serialisation est faite ICI mais la publication plus tard : le JSON ne depend que
 * de Jackson, donc de rien d'exterieur. Serialiser au format Confluent exigerait en revanche
 * le Schema Registry, et remettrait une dependance distante dans la transaction metier —
 * exactement ce que l'outbox existe pour en sortir.
 */
public class OutboxWriter {

    private final OutboxRepository repository;
    private final ObjectMapper objectMapper;
    private final TracePropagation tracePropagation;

    public OutboxWriter(OutboxRepository repository, ObjectMapper objectMapper,
            TracePropagation tracePropagation) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.tracePropagation = tracePropagation;
    }

    /**
     * @return la sequence attribuee a cet evenement pour son agregat
     */
    public long write(String topic, DomainEvent event) {
        String aggregateId = event.envelope().aggregateId();
        long sequence = repository.nextSequenceFor(aggregateId);

        repository.insert(new OutboxRecord(
                0L,
                aggregateId,
                sequence,
                event.envelope().eventType(),
                event.envelope().eventId(),
                event.envelope().correlationId(),
                event.partitionKey(),
                topic,
                objectMapper.writeValueAsString(event),
                0,
                // Capture ICI, et nulle part ailleurs : c'est le seul moment ou le span du cas
                // d'usage est actif. Au moment de la publication, ce thread n'existe plus.
                tracePropagation.currentTraceparent()));

        return sequence;
    }
}
