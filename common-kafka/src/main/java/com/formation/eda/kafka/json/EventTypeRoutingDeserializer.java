package com.formation.eda.kafka.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.events.EventTypeRegistry;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.subject.TopicRecordNameStrategy;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Deserialiseur d'evenements qui <b>aiguille sur le type</b>, pour les topics qui en portent
 * plusieurs.
 *
 * <p><b>Le probleme.</b> {@code json.value.type} designe UNE classe Java. Tant qu'un topic ne
 * transportait qu'un type, cela suffisait. Des la phase 6, {@code shop.payment.events.v1} porte
 * {@code PaymentAuthorized} et {@code PaymentDeclined}, et {@code shop.order.events.v1} portera
 * {@code OrderPlaced}, {@code OrderCancelled} et {@code OrderCompleted}. Avec une seule classe
 * configuree, le mauvais type arrive au constructeur compact du record, qui leve : un evenement
 * parfaitement valide part en DLT et se fait passer pour une panne.
 *
 * <p><b>Pourquoi le wire format ne suffit pas.</b> L'octet magique et l'id du schema disent QUEL
 * SCHEMA a servi, pas quelle classe Java instancier — et c'est voulu : un consumer Python lit le
 * meme message sans connaitre nos noms de classes. La correspondance type logique vers classe
 * Java est donc une decision de ce deploiement, et elle vit dans {@link EventTypeRegistry}, le
 * meme registre que celui du publisher d'outbox. Un type qui s'y trouve est relisible ici ;
 * l'oubli est rattrape par {@code SchemaCoherenceTest}.
 *
 * <p><b>Comment le type est trouve.</b> Le header {@code eventType} d'abord — il se lit sans
 * parser le payload. A defaut, {@code envelope.eventType} dans le payload lui-meme, qui est la
 * source de verite du contrat : un message republie par un outil tiers, ou produit par un autre
 * langage, peut arriver sans nos headers et reste parfaitement lisible.
 *
 * <p>Ce deserialiseur se place <b>derriere</b> {@code ErrorHandlingDeserializer}, comme celui de
 * Confluent : une exception levee ici devient un record a valeur nulle portant l'erreur en
 * header, donc un passage en DLT, et non une partition bloquee.
 */
public class EventTypeRoutingDeserializer implements Deserializer<DomainEvent> {

    private final EventTypeRegistry types;

    /**
     * Jackson 2, comme les serdes Confluent.
     *
     * <p>Memes reglages que {@link EventJsonSchemaSerializer}, et pour les memes raisons : le
     * module java.time pour lire un {@code Instant} ISO-8601, et {@code withExactBigDecimals}
     * pour qu'un montant garde son echelle au passage par l'arbre de noeuds (CLAUDE.md §5).
     */
    private final ObjectMapper jackson2 = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));

    private KafkaJsonSchemaDeserializer<JsonNode> delegate;

    public EventTypeRoutingDeserializer() {
        this(EventTypeRegistry.standard());
    }

    /** Pour les tests : un registre reduit, afin de verifier le cas du type inconnu. */
    public EventTypeRoutingDeserializer(EventTypeRegistry types) {
        this.types = types;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        Map<String, Object> merged = new HashMap<>(configs);

        // Aucun json.value.type : c'est tout l'objet de cette classe. Le delegue rend donc un
        // arbre de noeuds, et c'est nous qui choisissons la classe a construire.
        merged.remove("json.value.type");
        merged.put("json.value.type", JsonNode.class.getName());
        // Meme strategie de sujet que le producteur, sans quoi le sujet cherche a la lecture ne
        // serait pas celui qui a ete enregistre (<topic>-<titre>, le nom du topic compris).
        merged.put(isKey ? "key.subject.name.strategy" : "value.subject.name.strategy",
                TopicRecordNameStrategy.class.getName());
        // Validation a la lecture. Defaut false : un message hors contrat passerait sans un mot.
        // Elle n'est pas redondante avec celle du producteur — rien n'empeche un autre producteur,
        // mal configure, d'ecrire dans le topic : le broker ne lit pas les messages, et le
        // registre ne voit que les schemas.
        merged.putIfAbsent("json.fail.invalid.schema", true);
        // Defaut true : un champ inconnu ferait echouer la lecture. A false, un consumer qui n'a
        // pas encore le nouveau schema ignore les champs ajoutes — c'est ce qui rend l'evolution
        // BACKWARD supportable (cf. P2-T5).
        merged.putIfAbsent("json.fail.unknown.properties", false);

        delegate = new KafkaJsonSchemaDeserializer<>();
        delegate.configure(merged, isKey);
    }

    @Override
    public DomainEvent deserialize(String topic, byte[] data) {
        return deserialize(topic, null, data);
    }

    @Override
    public DomainEvent deserialize(String topic, Headers headers, byte[] data) {
        if (data == null) {
            // Tombstone : legitime sur un topic compacte, et un null doit rester un null.
            return null;
        }

        JsonNode payload = delegate.deserialize(topic, headers, data);
        String eventType = eventTypeOf(headers, payload);

        Class<? extends DomainEvent> target = types.classFor(eventType).orElseThrow(() ->
                new SerializationException(
                        "eventType inconnu de ce deploiement : " + eventType
                                + " (topic " + topic + "). Le jar de contrats est en retard, "
                                + "ou le type n'est pas declare dans EventTypeRegistry."));

        try {
            return jackson2.treeToValue(payload, target);
        } catch (RuntimeException | com.fasterxml.jackson.core.JsonProcessingException e) {
            // Enveloppee en SerializationException : c'est elle qu'ErrorHandlingDeserializer
            // attend, et c'est elle que le classement d'erreurs de la phase 4 range en
            // non-retryable. Une exception de Jackson passerait pour une panne a reessayer.
            throw new SerializationException(
                    "payload " + eventType + " illisible comme " + target.getSimpleName(), e);
        }
    }

    /**
     * Le header d'abord, le payload ensuite — et <b>les deux doivent s'accorder</b>.
     *
     * <p>WHY cet ordre : le header se lit sans parcourir l'arbre, et c'est lui que posent nos
     * producteurs. Mais il reste une commodite de transport — l'enveloppe du payload est le
     * contrat, et elle tranche quand le header manque.
     *
     * <p><b>WHY exiger l'accord des deux (differentiel de parseur).</b> Le delegue Confluent valide
     * le payload contre le schema dont l'<b>id est inscrit dans le message</b>, pas contre celui du
     * type annonce par le header. Le header, lui, voyage <b>hors</b> du payload : il n'est couvert
     * par aucune validation. Un message valide au regard du schema de {@code PaymentAuthorized},
     * mais portant un header {@code eventType: StockReserved}, serait donc valide d'un cote et
     * construit de l'autre comme une autre classe : la validation porterait sur un contrat et
     * l'interpretation sur un autre. L'enveloppe, elle, est <b>dans</b> le payload valide. Les
     * comparer ferme l'ecart sans un seul appel reseau de plus.
     *
     * <p>En cas de desaccord, c'est une {@code SerializationException} — donc un classement
     * non-retryable, donc la DLT : reessayer ne changerait rien a un message dont l'en-tete ment.
     */
    private static String eventTypeOf(Headers headers, JsonNode payload) {
        String fromHeader = null;
        if (headers != null) {
            Header header = headers.lastHeader(EventHeaders.EVENT_TYPE);
            if (header != null && header.value() != null) {
                fromHeader = new String(header.value(), StandardCharsets.UTF_8);
            }
        }

        JsonNode envelope = payload == null ? null : payload.get("envelope");
        JsonNode eventType = envelope == null ? null : envelope.get("eventType");
        String fromPayload = eventType != null && eventType.isTextual() ? eventType.asText() : null;

        if (fromHeader != null && fromPayload != null && !fromHeader.equals(fromPayload)) {
            throw new SerializationException(
                    "header eventType=" + fromHeader + " contredit envelope.eventType="
                            + fromPayload + " : seul le payload est couvert par la validation de "
                            + "schema, un header qui le contredit est refuse");
        }
        if (fromHeader != null) {
            return fromHeader;
        }
        if (fromPayload == null) {
            throw new SerializationException(
                    "ni header eventType ni envelope.eventType : impossible de choisir une classe");
        }
        return fromPayload;
    }

    @Override
    public void close() {
        if (delegate != null) {
            delegate.close();
        }
    }
}
