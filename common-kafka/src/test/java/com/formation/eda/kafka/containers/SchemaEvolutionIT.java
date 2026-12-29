package com.formation.eda.kafka.containers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.json.SchemaCatalog;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le garde-fou d'evolution des contrats (P10-T6) : <b>aucun schema du depot ne peut devenir
 * incompatible avec sa propre version precedente</b>.
 *
 * <p><b>Ce que ce test ajoute a {@link RealRegistryContractIT}.</b> Celui-la etablit que le
 * registre <i>sait</i> refuser un schema cassant : il enregistre une v1, la mute en memoire, et
 * constate le refus. C'est une propriete du <b>registre</b>, et elle ne protege pas le depot d'une
 * ligne — editer {@code OrderPlaced.json} pour faire passer {@code currency} de {@code string} a
 * {@code number} laissait, avant cette tache, l'integralite du build au vert. Le defaut n'aurait
 * ete vu qu'au deploiement, par le refus du registre de production, ou pire : si la compatibilite
 * du sujet y avait ete relachee, par des consumers incapables de relire les messages deja ecrits.
 *
 * <p><b>La question est donc : compatible AVEC QUOI ?</b> Un schema compare a lui-meme ne dit rien
 * — c'est la tautologie contre laquelle tout ce depot se bat. Une copie figee des schemas dans les
 * ressources de test serait une <b>declaration parallele</b>, qui diverge au premier oubli. La
 * seule reference qui ne se declare pas est l'<b>historique git</b> : le schema tel qu'il etait
 * avant la modification en cours. D'ou la forme de ce test — le texte du fichier au point de base
 * est enregistre comme v1 sous un sujet jetable, en BACKWARD, et c'est le texte de la copie de
 * travail qui lui est soumis.
 *
 * <p><b>Ce que « dans la CI » veut dire ici.</b> Le point de base par defaut est
 * {@code git merge-base HEAD main} : ce qui compte n'est pas le dernier commit (en CI la copie de
 * travail <i>est</i> le dernier commit, donc la comparaison serait vide), mais la branche
 * d'arrivee. {@code -Deda.schema.baseline=<ref>} le surcharge — c'est par la que
 * {@code .github/workflows/schema-compatibility.yml} passe {@code origin/<base_ref>} de la pull
 * request.
 */
@DisplayName("l'evolution des contrats : aucun schema ne casse sa version precedente")
class SchemaEvolutionIT {

    private static final SchemaCatalog CATALOG = new SchemaCatalog();
    private static final Path SCHEMA_DIRECTORY =
            Paths.get("common-events/src/main/resources/schemas");

    private static SchemaRegistryClient registry;
    private static String baselineRef;

    @BeforeAll
    static void connectAndResolveBaseline() {
        // La liste de providers, sans quoi la RELECTURE d'un schema JSON echoue (CLAUDE.md §5).
        registry = new CachedSchemaRegistryClient(IntegrationStack.registryUrl(), 100,
                List.of(new JsonSchemaProvider()), null);
        baselineRef = resolveBaselineRef();
    }

    @Test
    @DisplayName("les douze schemas ecrits a la main sont acceptes par le registre reel")
    void everyHandWrittenSchemaIsAcceptedByTheRealRegistry() throws Exception {
        Map<String, String> rejected = new LinkedHashMap<>();
        int accepted = 0;

        for (String eventType : CATALOG.declaredEventTypes()) {
            try {
                // Sous son VRAI sujet : enregistrer deux fois le meme texte rend le meme id, donc
                // l'operation est idempotente et ne cree pas de version.
                int id = registry.register(CATALOG.subjectFor(eventType),
                        CATALOG.schemaFor(eventType));
                assertThat(id).as("l'id attribue a %s", eventType).isPositive();
                JsonSchema stored = (JsonSchema) registry.getSchemaById(id);
                // Le titre vient du FICHIER : derive de la classe il porterait une espace, donc un
                // autre sujet. Et c'est ce titre qui sert de eventType a l'aiguillage.
                assertThat(stored.canonicalString())
                        .as("le titre de %s doit etre celui du fichier", eventType)
                        .contains("\"title\":\"" + eventType + "\"");
                accepted++;
            }
            catch (Exception refusal) {
                rejected.put(eventType, rootMessage(refusal));
            }
        }

        // WHY ce test, qui a l'air d'une formalite : le bloc « envelope » des schemas est un $ref
        // vers #/definitions/EventEnvelope. Un schema ecrit en recopiant un voisin sans ses
        // definitions part en 422 « Invalid JSON », et la reponse renvoie TOUT le schema, donc
        // designe le payload et non la reference pendante (paye en P9-T5). Avant cette tache, un
        // seul des douze schemas etait soumis au registre reel.
        assertThat(rejected).as("schemas refuses par le registre reel").isEmpty();
        assertThat(accepted).as("nombre de schemas soumis au registre reel")
                .isEqualTo(CATALOG.declaredEventTypes().size());
    }

    @Test
    @DisplayName("aucun schema ne rompt la compatibilite BACKWARD avec sa version du point de base")
    void noSchemaBreaksItsBaselineVersion() throws Exception {
        List<String> breaking = new ArrayList<>();
        List<String> withoutBaseline = new ArrayList<>();
        int compared = 0;

        for (String eventType : CATALOG.declaredEventTypes()) {
            Optional<String> baseline = fileAtBaseline(eventType);
            if (baseline.isEmpty()) {
                // Un schema ne doit sa compatibilite qu'a un predecesseur : un contrat NE de cette
                // branche n'en a pas, et il n'y a rien a verifier. Ce n'est pas un echec — mais ce
                // n'est pas non plus un succes, d'ou la liste rendue dans le message.
                withoutBaseline.add(eventType);
                continue;
            }

            // WHY un sujet JETABLE et non le vrai : y soumettre la version de travail en ferait une
            // v2, et le prochain passage comparerait le fichier a lui-meme. Le garde-fou se
            // transformerait en tautologie, silencieusement, des la deuxieme execution.
            String subject = CATALOG.subjectFor(eventType) + "-baseline-check";
            registry.register(subject, new JsonSchema(baseline.get()));
            // Pose explicitement : laissee au defaut de l'image, une compatibilite a NONE rendrait
            // ce test vert en n'exercant plus rien.
            registry.updateCompatibility(subject, "BACKWARD");

            // WHY le fichier sur DISQUE et non CATALOG.schemaFor(...) : le catalogue lit le
            // CLASSPATH, donc la copie que le dernier build a mise dans target/classes — ou, si le
            // module n'a pas ete reconstruit, celle du jar installe dans le depot local. Le premier
            // sabotage de cette tache n'a donc rien declenche : le fichier etait casse sur le
            // disque et le test comparait l'artefact d'avant, parfaitement sain. Les deux cotes de
            // la comparaison doivent venir de la MEME source — le depot git, pas le build.
            boolean stillCompatible = registry.testCompatibility(subject,
                    new JsonSchema(fileInWorkingTree(eventType)));
            if (!stillCompatible) {
                // La regle que le registre a fait jouer, et non un simple nom de schema : sans
                // elle, la personne qui lit l'echec doit refaire la mesure a la main.
                List<String> reasons = registry
                        .testCompatibilityVerbose(subject, new JsonSchema(fileInWorkingTree(eventType)))
                        .stream().filter(line -> line.contains("errorType")).toList();
                breaking.add(eventType + " " + reasons);
            }
            compared++;
        }

        assertThat(breaking)
                .as("ces schemas ne peuvent plus relire les messages deja ecrits ; point de base "
                        + "%s, %d schemas compares, sans predecesseur : %s",
                        baselineRef, compared, withoutBaseline)
                .isEmpty();

        // WHY cette seconde assertion : un point de base qui ne resout aucun fichier ferait zero
        // comparaison et laisserait le test vert. C'est le mode de panne d'un garde-fou base sur
        // l'historique, et il est muet. La resolution de la ref echoue deja vite (voir
        // resolveBaselineRef), ceci en est le filet.
        assertThat(compared).as("nombre de schemas reellement compares au point de base %s",
                baselineRef).isPositive();
    }

    @Test
    @DisplayName("un champ obligatoire AJOUTE est REFUSE, et le registre nomme la regle")
    void anAddedRequiredFieldIsRefused() throws Exception {
        String subject = CATALOG.subjectFor(OrderPlaced.TYPE) + "-required-field-check";
        JsonSchema v1 = CATALOG.schemaFor(OrderPlaced.TYPE);
        registry.register(subject, v1);
        registry.updateCompatibility(subject, "BACKWARD");

        String withExtraRequired = addProperty(v1.canonicalString(), "loyaltyTier", true);
        assertThat(withExtraRequired).as("la mutation doit vraiment modifier le schema")
                .isNotEqualTo(v1.canonicalString());

        assertThat(registry.testCompatibility(subject, new JsonSchema(withExtraRequired)))
                .as("un champ obligatoire de plus rend les messages v1 invalides").isFalse();

        // WHY nommer la regle du registre plutot que se contenter du false : le verdict depend de
        // la famille de schemas et de la version du registre, et le message dit laquelle a mordu.
        // Mesure contre cp-schema-registry 8.4.1 : REQUIRED_PROPERTY_ADDED_TO_UNOPEN_CONTENT_MODEL,
        // « unopen » designant le additionalProperties:false que portent tous les schemas du depot.
        // Et le refus ne tient PAS a cette fermeture : mesure faite sur le meme schema prive de son
        // additionalProperties, le verdict reste false.
        assertThat(registry.testCompatibilityVerbose(subject, new JsonSchema(withExtraRequired))
                .toString())
                .as("la regle nommee par le registre")
                .contains("REQUIRED_PROPERTY_ADDED");
    }

    @Test
    @DisplayName("un schema INCHANGE est juge compatible : par ou un test de ce genre devient vide")
    void anunchangedSchemaIsJudgedCompatible() throws Exception {
        String subject = CATALOG.subjectFor(OrderPlaced.TYPE) + "-unchanged-check";
        JsonSchema v1 = CATALOG.schemaFor(OrderPlaced.TYPE);
        registry.register(subject, v1);
        registry.updateCompatibility(subject, "BACKWARD");

        // WHY epingler une evidence. C'est le mode de panne de tout test de compatibilite ecrit a
        // partir d'une mutation de TEXTE : une ancre qui ne trouve pas sa cible rend le schema
        // intact, le registre le juge compatible, et le test conclut « ce changement passe » sur un
        // changement qui n'a jamais eu lieu. Une conclusion fausse a ete tiree exactement ainsi
        // dans ce depot (CLAUDE.md §5). D'ou l'assertion isNotEqualTo avant chaque soumission.
        assertThat(registry.testCompatibility(subject, v1))
                .as("le registre juge compatible un schema identique au sien").isTrue();

        // Et il ne cree pas de version : rien ne signale non plus le passage a vide.
        registry.register(subject, v1);
        assertThat(registry.getAllVersions(subject))
                .as("un enregistrement a l'identique ne cree aucune version").containsExactly(1);
    }

    // ---------------------------------------------------------------- git

    /** Le texte du schema tel qu'il est sur le disque, et non tel que le build l'a copie. */
    private static String fileInWorkingTree(String eventType) throws IOException {
        return Files.readString(repositoryRoot().resolve(SCHEMA_DIRECTORY)
                .resolve(eventType + ".json"), StandardCharsets.UTF_8);
    }

    /**
     * Le texte du schema au point de base, ou vide si le fichier n'y existait pas.
     *
     * <p>Lu par {@code git show}, et non par un fichier recopie : c'est la seule reference que le
     * depot ne peut pas contredire par oubli.
     */
    private static Optional<String> fileAtBaseline(String eventType) throws Exception {
        String path = SCHEMA_DIRECTORY.resolve(eventType + ".json").toString().replace('\\', '/');
        GitResult result = git("show", baselineRef + ":" + path);
        return result.exitCode() == 0 ? Optional.of(result.output()) : Optional.empty();
    }

    /**
     * Le point de base : {@code -Deda.schema.baseline}, sinon la base de fusion avec {@code main}.
     *
     * <p>WHY pas {@code HEAD} : en CI la copie de travail EST le dernier commit, donc comparer a
     * {@code HEAD} ne compare rien. Ce qui protege un contrat est sa version sur la branche
     * d'ARRIVEE — d'ou {@code merge-base} en local et {@code origin/<base_ref>} en pull request.
     */
    private static String resolveBaselineRef() {
        String configured = System.getProperty("eda.schema.baseline");
        String candidate = configured;
        if (candidate == null) {
            GitResult mergeBase = gitQuietly("merge-base", "HEAD", "main");
            candidate = mergeBase.exitCode() == 0 ? mergeBase.output().strip() : "HEAD";
        }
        GitResult resolved = gitQuietly("rev-parse", "--verify", candidate + "^{commit}");
        if (resolved.exitCode() != 0) {
            throw new IllegalStateException("point de base git introuvable : " + candidate
                    + " (passe par -Deda.schema.baseline)");
        }
        return candidate;
    }

    private record GitResult(int exitCode, String output) {}

    private static GitResult gitQuietly(String... arguments) {
        try {
            return git(arguments);
        }
        catch (Exception unavailable) {
            throw new IllegalStateException("git indisponible", unavailable);
        }
    }

    private static GitResult git(String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of("git"));
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command)
                .directory(repositoryRoot().toFile())
                .redirectErrorStream(false)
                .start();
        String output;
        try (InputStream in = process.getInputStream()) {
            output = drain(in);
        }
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("git " + String.join(" ", arguments) + " ne rend pas");
        }
        return new GitResult(process.exitValue(), output);
    }

    private static String drain(InputStream in) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        in.transferTo(buffer);
        return buffer.toString(StandardCharsets.UTF_8);
    }

    private static Path repositoryRoot() {
        Path current = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            Path pom = current.resolve("pom.xml");
            if (Files.isRegularFile(pom) && declaresModules(pom)) {
                return current;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("racine du depot introuvable depuis "
                + System.getProperty("user.dir"));
    }

    private static boolean declaresModules(Path pom) {
        try {
            return Files.readString(pom, StandardCharsets.UTF_8).contains("<modules>");
        }
        catch (IOException unreadable) {
            return false;
        }
    }

    // ---------------------------------------------------------------- mutations

    private static String addProperty(String schemaText, String field, boolean required) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode schema = (ObjectNode) mapper.readTree(schemaText);
            ((ObjectNode) schema.get("properties")).putObject(field).put("type", "string");
            if (required) {
                schema.withArray("required").add(field);
            }
            return mapper.writeValueAsString(schema);
        }
        catch (Exception malformed) {
            throw new IllegalStateException(malformed);
        }
    }

    private static String rootMessage(Throwable failure) {
        Throwable root = failure;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + " : " + root.getMessage();
    }
}
