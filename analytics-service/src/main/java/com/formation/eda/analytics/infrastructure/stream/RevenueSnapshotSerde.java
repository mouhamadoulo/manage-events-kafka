package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.RevenueSnapshot;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serde de l'agregat de CA, pour le changelog de son state store.
 *
 * <p><b>Pourquoi PAS le format Confluent, contrairement aux evenements.</b> Un
 * {@link RevenueSnapshot} n'est pas un evenement metier : c'est un etat interne a cette
 * topologie, qui ne traverse aucun contrat et que personne d'autre ne lit. L'inscrire au Schema
 * Registry y ajouterait un sujet qui n'engage personne, et surtout le ferait entrer dans la
 * compatibilite BACKWARD : changer un champ d'un agregat interne deviendrait une evolution de
 * contrat a negocier. L'etat interne doit pouvoir changer avec le code qui le produit — au prix,
 * assume, de devoir effacer le changelog quand sa forme change (l'application.id en est la
 * poignee, cf. application.yml).
 *
 * <p><b>Jackson 3 ici, Jackson 2 pour les evenements.</b> Les serdes Confluent serialisent en
 * Jackson 2 (CLAUDE.md §5) ; rien ne l'impose a un serde maison, et Jackson 3 est celui de
 * Spring Boot 4. Les deux coexistent sans conflit, les packages differant
 * ({@code tools.jackson} contre {@code com.fasterxml}).
 *
 * <p><b>{@code WRITE_BIGDECIMAL_AS_PLAIN}, et son demenagement.</b> En Jackson 2 l'option vit
 * sur {@code JsonWriteFeature} ; en Jackson 3 elle est passee sur {@code StreamWriteFeature}, et
 * {@code JsonWriteFeature} existe toujours, sans elle. L'erreur de compilation est donc franche,
 * mais elle ne dit pas ou chercher. Sans cette option, un total de 120,00 EUR peut
 * partir en {@code 1.2E+2} : valide au regard du JSON, relu sans erreur, et illisible pour un
 * humain qui inspecte le changelog. C'est la meme perte silencieuse que
 * {@code valueToTree} d'un {@code BigDecimal} cote producteur, par un autre chemin — d'ou un
 * test qui fige l'echelle plutot qu'un commentaire qui l'espere.
 */
public final class RevenueSnapshotSerde implements Serde<RevenueSnapshot> {

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
            .build();

    @Override
    public Serializer<RevenueSnapshot> serializer() {
        return (topic, snapshot) -> snapshot == null
                ? null
                : MAPPER.writeValueAsBytes(snapshot);
    }

    @Override
    public Deserializer<RevenueSnapshot> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) {
                return null;
            }
            try {
                return MAPPER.readValue(bytes, RevenueSnapshot.class);
            } catch (RuntimeException e) {
                // Enveloppee : c'est SerializationException que le moteur Streams sait classer.
                throw new SerializationException(
                        "instantane de CA illisible depuis le changelog de " + topic
                                + " — la forme de l'agregat a-t-elle change sans que "
                                + "l'application.id ait suivi ?", e);
            }
        };
    }
}
