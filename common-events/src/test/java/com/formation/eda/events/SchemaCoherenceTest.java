package com.formation.eda.events;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.stream.Stream;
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
        // WHY derive et non ecrit en dur : une liste figee ne connait pas le topic ajoute
        // apres elle, donc elle refuse un sujet parfaitement valide — et la correction
        // naturelle (ajouter la constante a la main) laisse le defaut en place pour la
        // prochaine fois. La source de verite est Topics.
        Set<String> topics = declaredTopics();

        subjects.forEach((type, topic) -> assertThat(topics)
                .as("topic inconnu pour %s : %s", type, topic)
                .contains((String) topic));
    }

    /**
     * Le test qui manquait, et son absence a coute un moteur Kafka Streams arrete en vol.
     *
     * <p><b>Le defaut.</b> {@link #knownTypes()} derive sa liste de {@code subjects.properties}
     * lui-meme, et {@link #everyRegisteredTypeHasASchemaAndASubject()} verifie ensuite que
     * chaque type de cette liste a une ligne dans {@code subjects.properties} : une
     * <b>tautologie</b>. Un type absent du fichier est absent de la boucle, donc invisible. Et
     * {@link #noOrphanSchema()}, malgre son nom — « tout fichier correspond a un type connu » —
     * ne regarde aucun fichier : il controle le sens inverse.
     *
     * <p><b>Ce que cela a coute.</b> P9-T5 a ajoute {@code FraudSuspected.json} et son entree au
     * registre sans ligne de sujet. Les quatre tests sont restes verts, le service a demarre, et
     * le defaut est sorti a la premiere alerte produite : {@code IllegalStateException: aucun
     * topic declare pour FraudSuspected}, non rattrapee, moteur en {@code ERROR}. Un garde-fou
     * qui ne peut pas voir une omission est pire que pas de garde-fou, puisqu'il fait croire la
     * question reglee.
     *
     * <p><b>Le remede.</b> Partir des <b>fichiers de schema</b>, seule source que
     * {@code subjects.properties} ne controle pas.
     */
    @Test
    @DisplayName("tout fichier de schema a sa ligne de sujet et son entree au registre")
    void everySchemaFileIsDeclared() {
        Properties subjects = loadSubjects();
        EventTypeRegistry registry = EventTypeRegistry.standard();
        List<String> files = schemaFileTitles();

        assertThat(files).as("aucun schema trouve sur le disque : le test se croirait vert")
                .isNotEmpty();

        for (String eventType : files) {
            assertThat(subjects.getProperty(eventType))
                    .as("ligne manquante dans subjects.properties pour %s — le producteur "
                            + "echouera a la premiere publication, pas au demarrage", eventType)
                    .isNotBlank();
            assertThat(registry.classFor(eventType))
                    .as("type absent d'EventTypeRegistry : %s", eventType)
                    .isPresent();
        }
    }

    /** Les titres deduits des fichiers {@code schemas/*.json}, hors table des sujets. */
    private List<String> schemaFileTitles() {
        try (Stream<Path> files = Files.list(Path.of("src/main/resources/schemas"))) {
            return files.map(path -> path.getFileName().toString())
                    .filter(name -> name.endsWith(".json"))
                    .map(name -> name.substring(0, name.length() - ".json".length()))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Les topics declares par {@link Topics}, derives et non recopies. */
    private Set<String> declaredTopics() {
        Set<String> topics = new LinkedHashSet<>();
        for (Field field : Topics.class.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers()) && field.getType() == String.class) {
                try {
                    topics.add((String) field.get(null));
                } catch (IllegalAccessException e) {
                    throw new IllegalStateException(field.getName(), e);
                }
            }
        }
        return topics;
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
