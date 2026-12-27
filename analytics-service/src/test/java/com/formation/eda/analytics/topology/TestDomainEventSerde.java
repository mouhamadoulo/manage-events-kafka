package com.formation.eda.analytics.topology;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventTypeRegistry;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Un serde d'evenement pour les tests de topologie, <b>sans Schema Registry</b>.
 *
 * <p><b>Pourquoi ce n'est pas le serde de production, et pourquoi c'est legitime.</b>
 * {@code DomainEventSerde} delegue a Confluent, donc exige un {@code schema.registry.url} et le
 * format de transport {@code [0x00][id sur 4 octets][JSON]}. Rien de tout cela n'appartient a la
 * topologie : le binder construit la source et le puits, et la fonction testee ne recoit qu'un
 * {@code KStream} deja deserialise. Le contrat de serialisation est garde ailleurs — schemas,
 * sujets, serdes ont leurs propres tests — et le melanger ici rendrait un test de <b>fenetrage</b>
 * dependant d'un registre.
 *
 * <p>L'aiguillage reprend en revanche le <b>repli</b> du deserialiseur de production : le type
 * est lu dans {@code envelope.eventType} du payload, et non dans un en-tete — un
 * {@code TopologyTestDriver} n'en pose aucun.
 */
public final class TestDomainEventSerde implements Serde<DomainEvent> {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final EventTypeRegistry TYPES = EventTypeRegistry.standard();

    @Override
    public Serializer<DomainEvent> serializer() {
        return (topic, event) -> event == null
                ? null
                : MAPPER.writeValueAsString(event).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Deserializer<DomainEvent> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            String json = new String(bytes, StandardCharsets.UTF_8);
            String eventType = MAPPER.readTree(json).path("envelope").path("eventType").asString();
            Class<? extends DomainEvent> type = TYPES.classFor(eventType).orElseThrow(
                    () -> new IllegalStateException("type inconnu du registre : " + eventType));
            return MAPPER.readValue(json, type);
        };
    }
}
