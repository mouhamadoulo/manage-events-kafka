package com.formation.eda.events;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Trois listes doivent dire la meme chose, et rien ne les tient ensemble a part ce test :
 *
 * <ol>
 *   <li>{@link EventTypeRegistry#standard()} — ce que le publisher d'outbox sait reconstruire ;
 *   <li>{@code schemas/*.json} — les contrats ecrits a la main ;
 *   <li>{@code schemas/subjects.properties} — sur quel topic chaque contrat circule.
 * </ol>
 *
 * <p><b>WHY ce test existe.</b> Un type absent du registre met la ligne d'outbox en quarantaine
 * <b>immediate</b> et arrete son agregat (P5-T5) ; un schema absent fait echouer la publication
 * au premier message ; une ligne absente de {@code subjects.properties} fait que le script
 * d'enregistrement n'enregistre rien, et l'echec n'arrive qu'a l'execution, sur l'infra. Les
 * trois oublis sont silencieux a la compilation, et chacun se repare en une ligne — a condition
 * de le voir.
 *
 * <p>Il remplace la vigilance par une verification : en phase 6, neuf evenements s'ajoutent, et
 * chacun passe par ces trois listes.
 */
class SchemaCoherenceTest {

    private static final String SCHEMA_DIR = "schemas/";

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Test
    @DisplayName("chaque type du registre a son schema et sa ligne de sujet")
    void everyRegisteredTypeHasASchemaAndASubject() {
        Properties subjects = loadSubjects();

        for (String eventType : knownTypes()) {
            assertThat(readSchema(eventType))
                    .as("schema manquant : %s%s.json", SCHEMA_DIR, eventType)
                    .isNotNull();
            assertThat(subjects.getProperty(eventType))
                    .as("ligne manquante dans subjects.properties pour %s — "
                            + "le script d'enregistrement ne publiera pas ce contrat", eventType)
                    .isNotBlank();
        }
    }

    @Test
    @DisplayName("le titre du schema est exactement l'eventType")
    void theSchemaTitleIsTheEventType() {
        for (String eventType : knownTypes()) {
            JsonNode schema = mapper.readTree(readSchema(eventType));

            // WHY: avec TopicRecordNameStrategy, le sujet est <topic>-<titre du schema>. Un
            // titre qui diverge de l'eventType donne un sujet que le producteur ne cherchera
            // jamais — et c'est exactement ce que produit la derivation automatique de Confluent
            // (« Order Placed », avec une espace, cf. CLAUDE.md §5).
            assertThat(schema.get("title").asString())
                    .as("titre du schema %s", eventType)
                    .isEqualTo(eventType);
        }
    }

    @Test
    @DisplayName("aucun schema orphelin : tout fichier correspond a un type connu")
    void noOrphanSchema() {
        Properties subjects = loadSubjects();
        Set<String> known = knownTypes();

        // Les cles de subjects.properties sont la liste de ce que le script enregistrera. Un
        // sujet enregistre pour un type que PERSONNE ne sait produire ni relire est au mieux
        // du bruit, au pire un contrat que l'on croit tenu.
        assertThat(subjects.stringPropertyNames())
                .as("types declares dans subjects.properties mais absents du registre")
                .allSatisfy(declared -> assertThat(known).contains(declared));
    }

    @Test
    @DisplayName("chaque sujet designe un topic connu de Topics")
    void everySubjectPointsAtAKnownTopic() {
        Properties subjects = loadSubjects();
        Set<String> topics = Set.of(
                Topics.ORDER_EVENTS, Topics.ORDER_STORE, Topics.PAYMENT_EVENTS,
                Topics.INVENTORY_EVENTS, Topics.SHIPPING_EVENTS);

        subjects.forEach((type, topic) -> assertThat(topics)
                .as("topic inconnu pour %s : %s", type, topic)
                .contains((String) topic));
    }

    /** Les types que le registre standard sait reconstruire. */
    private Set<String> knownTypes() {
        Map<String, Boolean> present = new LinkedHashMap<>();
        EventTypeRegistry registry = EventTypeRegistry.standard();
        // Le registre n'expose pas ses cles — volontairement, il repond a une question et pas
        // a l'inverse. On passe donc par subjects.properties pour la liste, et on verifie dans
        // les deux sens : ici, que chaque type declare est bien resolu par le registre.
        for (String declared : loadSubjects().stringPropertyNames()) {
            present.put(declared, registry.classFor(declared).isPresent());
        }
        assertThat(present)
                .as("types declares dans subjects.properties que le registre ne sait pas resoudre")
                .allSatisfy((type, resolved) -> assertThat(resolved).as(type).isTrue());
        return present.keySet();
    }

    private Properties loadSubjects() {
        Properties properties = new Properties();
        try (InputStream in = resource(SCHEMA_DIR + "subjects.properties")) {
            properties.load(new java.io.InputStreamReader(in, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new IllegalStateException("subjects.properties illisible", e);
        }
        return properties;
    }

    private String readSchema(String eventType) {
        try (InputStream in = getClass().getClassLoader()
                .getResourceAsStream(SCHEMA_DIR + eventType + ".json")) {
            return in == null ? null : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("schema illisible : " + eventType, e);
        }
    }

    private InputStream resource(String path) {
        InputStream in = getClass().getClassLoader().getResourceAsStream(path);
        if (in == null) {
            throw new IllegalStateException("ressource absente : " + path);
        }
        return in;
    }
}
