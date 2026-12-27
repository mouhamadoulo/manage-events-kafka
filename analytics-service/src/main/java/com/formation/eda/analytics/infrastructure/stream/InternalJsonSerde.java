package com.formation.eda.analytics.infrastructure.stream;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serde JSON d'un agregat INTERNE a une topologie, pour son changelog ou un topic de
 * repartition.
 *
 * <p><b>Pourquoi ces etats ne passent pas par le Schema Registry.</b> Un agregat interne n'est
 * lu par personne d'autre que la topologie qui l'ecrit. L'enregistrer ferait d'un simple
 * changement de forme — ajouter un compteur a une position de stock — une evolution de contrat a
 * negocier, pour un sujet dont l'unique consommateur est le producteur lui-meme. En echange, le
 * changement de forme devient la responsabilite de l'{@code application.id} : le modifier
 * abandonne les anciens changelogs, et ne pas le modifier fait lire un ancien etat avec le
 * nouveau code. D'ou le message d'erreur de la deserialisation, qui pose la question.
 *
 * <p><b>Pourquoi une classe de base.</b> Les trois premiers serdes de cette topologie
 * ({@code RevenueSnapshot}, {@code StockPosition}, {@code OrderLineDemand}) etaient identiques a
 * la classe pres — dette notee a la fin de P9-T4, soldee ici avant d'en ecrire un quatrieme. Les
 * sous-classes se reduisent a nommer leur type et ce qu'elles transportent.
 *
 * @param <T> l'agregat transporte, un record immuable du paquet {@code domain}
 */
public abstract class InternalJsonSerde<T> implements Serde<T> {

    /**
     * Mapper par defaut, suffisant pour un agregat qui ne porte que des entiers et du texte.
     *
     * <p>Un agregat porteur de monnaie en exige un autre : voir {@link RevenueSnapshotSerde} et
     * {@code StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN}.
     */
    protected static final ObjectMapper DEFAULT_MAPPER = JsonMapper.builder().build();

    private final Class<T> type;
    private final String label;
    private final ObjectMapper mapper;

    protected InternalJsonSerde(Class<T> type, String label) {
        this(type, label, DEFAULT_MAPPER);
    }

    protected InternalJsonSerde(Class<T> type, String label, ObjectMapper mapper) {
        this.type = type;
        this.label = label;
        this.mapper = mapper;
    }

    @Override
    public final Serializer<T> serializer() {
        return (topic, value) -> value == null ? null : mapper.writeValueAsBytes(value);
    }

    @Override
    public final Deserializer<T> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return mapper.readValue(bytes, type);
            } catch (RuntimeException e) {
                throw new SerializationException(
                        label + " illisible depuis " + topic + " — la forme de l'agregat a-t-elle "
                                + "change sans que l'application.id ait suivi ?", e);
            }
        };
    }
}
