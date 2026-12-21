package com.formation.eda.kafka.outbox;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.EventHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Publication d'un evenement sur Kafka.
 *
 * <p>Phase 3 : le producteur est configure pour ne pas perdre et ne pas dupliquer
 * (cf. {@code application.yml}, section {@code producer}). Ce qui reste a la charge du code,
 * ici, c'est de <b>regarder le resultat de l'envoi</b>.
 *
 * <p>Phase 5 : toute publication issue d'un changement d'etat en base passe desormais par
 * l'outbox transactionnel. Ce publisher reste le seul endroit qui parle a Kafka — c'est
 * {@code OutboxPublisher} qui l'appelle, depuis un thread separe, apres que la transaction
 * metier a commite.
 *
 * <p>WHY cette classe vit dans {@code common-kafka} et non dans {@code order-service} :
 * {@code OutboxPublisher} en a besoin, et {@code common-kafka} ne peut pas dependre d'un
 * service. Reconstituer {@code ProducerRecord} + headers de son cote dupliquerait la pose des
 * headers de contrat, exactement la divergence que le commentaire ci-dessus met en garde
 * contre. Les 5 services de la saga (phase 6) en auront de toute facon besoin.
 */
public class KafkaEventPublisher implements EventPublisher {

    // L'enveloppe est dans le payload, mais ces quatre champs sont AUSSI en headers.
    // WHY ces alias plutot que des litteraux : les noms vivent desormais dans
    // EventHeaders (common-events), parce qu'un nom de header est un element de contrat et
    // que l'intercepteur d'idempotence de common-kafka doit lire exactement le meme.
    // Deux chaines recopiees a la main divergeraient d'un caractere sans que rien n'echoue.
    public static final String HEADER_EVENT_ID = EventHeaders.EVENT_ID;
    public static final String HEADER_EVENT_TYPE = EventHeaders.EVENT_TYPE;
    public static final String HEADER_CORRELATION_ID = EventHeaders.CORRELATION_ID;
    public static final String HEADER_CAUSATION_ID = EventHeaders.CAUSATION_ID;

    private static final Logger log = LoggerFactory.getLogger(KafkaEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Envoi synchrone : on attend l'accuse du broker avant de repondre au client HTTP.
     *
     * <p>WHY attendre : {@code send()} rend la main des que le record est dans le buffer du
     * producteur, pas quand il est ecrit. Repondre 202 sans attendre voudrait dire « acceptee »
     * alors que l'evenement peut encore echouer — et il n'y a ici aucune outbox pour le
     * rattraper. Le cout est assume : le thread HTTP attend le reseau, et le debit d'un envoi
     * unitaire est mediocre (cf. P3-T5, qui mesure l'ecart avec un envoi en rafale).
     */
    @Override
    public Publication publish(String topic, DomainEvent event) {
        EventEnvelope envelope = event.envelope();
        try {
            SendResult<String, Object> result = send(topic, event).join();
            RecordMetadata metadata = result.getRecordMetadata();

            log.info("publie {} eventId={} cle={} -> {}-{} offset={}",
                    envelope.eventType(),
                    envelope.eventId(),
                    event.partitionKey(),
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset());

            return new Publication(metadata.topic(), metadata.partition(), metadata.offset());
        } catch (CompletionException e) {
            // join() emballe la cause dans une CompletionException. La deballer evite une
            // trace a deux etages et laisse voir l'exception Kafka reelle
            // (TimeoutException, RecordTooLargeException, SerializationException...).
            Throwable cause = e.getCause() == null ? e : e.getCause();
            log.error("echec de publication {} eventId={} cle={} : {}",
                    envelope.eventType(), envelope.eventId(), event.partitionKey(),
                    cause.toString());
            throw new EventPublicationFailedException(
                    "publication de " + envelope.eventType() + " refusee : " + cause.getMessage(),
                    cause);
        }
    }

    /**
     * Envoi asynchrone, avec un <b>callback d'echec obligatoire</b>.
     *
     * <p>WHY ce garde-fou : {@code kafkaTemplate.send(record)} sans rien faire du
     * {@code CompletableFuture} compile, passe les tests et perd les messages en silence. Un
     * echec de livraison n'apparait alors ni dans les logs, ni dans une metrique, ni pour le
     * client. C'est le piege le plus courant du producteur Kafka, et il ne se voit pas a la
     * relecture : il n'y a <b>rien</b> a lire.
     *
     * <p>Utilise par l'outil de rafale des experiences (P3-T3 a P3-T5), ou attendre chaque
     * accuse un par un rendrait toute mesure de debit absurde.
     */
    public CompletableFuture<SendResult<String, Object>> publishAsync(String topic, DomainEvent event) {
        EventEnvelope envelope = event.envelope();
        return send(topic, event).whenComplete((result, failure) -> {
            if (failure != null) {
                log.error("echec de publication asynchrone {} eventId={} : {}",
                        envelope.eventType(), envelope.eventId(), failure.toString());
            }
        });
    }

    private CompletableFuture<SendResult<String, Object>> send(String topic, DomainEvent event) {
        EventEnvelope envelope = event.envelope();

        // Partition laissee a null : c'est le partitioner qui choisit, a partir du hash de la
        // cle. Imposer un numero de partition ici reviendrait a recoder le partitionnement a
        // la main et a casser la repartition des qu'on ajoute des partitions.
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(topic, null, event.partitionKey(), event);
        header(record, HEADER_EVENT_ID, envelope.eventId().toString());
        header(record, HEADER_EVENT_TYPE, envelope.eventType());
        header(record, HEADER_CORRELATION_ID, envelope.correlationId());
        // Nul sur une racine et sur une expiration : header() ne pose alors RIEN, et c'est le
        // contrat (cf. EventHeaders.CAUSATION_ID). Poser "" ou "null" ferait croire a une cause
        // perdue, et casserait le filtre « header absent » qui isole les debuts de saga.
        header(record, HEADER_CAUSATION_ID, envelope.causationId());

        return kafkaTemplate.send(record);
    }

    private static void header(ProducerRecord<String, ?> record, String name, String value) {
        if (value != null) {
            record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
