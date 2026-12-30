package com.formation.eda.kafka.observability;

import static com.formation.eda.kafka.observability.AlertingRulesTest.withoutComments;
import static com.formation.eda.kafka.observability.ObservabilityWiringTest.mainSources;
import static com.formation.eda.kafka.observability.ObservabilityWiringTest.repositoryRoot;
import static com.formation.eda.kafka.observability.ObservabilityWiringTest.serviceConfigurations;
import static org.assertj.core.api.Assertions.assertThat;

import com.formation.eda.kafka.observability.TracePropagation;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Garde-fous du tracing distribue (P11-T4).
 *
 * <p>Ce que ces tests gardent n'est pas du comportement, c'est du <b>cablage</b> : trois reglages
 * que rien ne compile, dont l'absence ne leve jamais, et dont le symptome est une trace qui a
 * l'air complete. Mesure avant correction, sur l'infra reelle : cinq services instrumentes, 560
 * traces, et <b>aucune</b> a plus d'un service.
 */
@DisplayName("le cablage du tracing distribue")
class TracingWiringTest {

    @Test
    @DisplayName("chaque service echantillonne tout et exporte vers un point OTLP")
    void everyServiceExportsTraces() throws Exception {
        Map<String, String> configurations = serviceConfigurations();
        assertThat(configurations).as("aucun service trouve : chemin faux ?").isNotEmpty();

        List<String> sansTracing = new ArrayList<>();
        List<String> malEchantillonnes = new ArrayList<>();
        for (Map.Entry<String, String> service : configurations.entrySet()) {
            String management = withoutComments(service.getValue());
            if (!management.contains("otlp:") || !management.contains("endpoint:")) {
                sansTracing.add(service.getKey());
            }
            // 0.1 est le DEFAUT de management.tracing.sampling.probability : neuf commandes sur
            // dix ne laisseraient aucune trace, et c'est en cherchant celle qui a echoue qu'on
            // s'en apercevrait. Un labo veut 1.0, explicitement.
            if (!management.contains("probability: ${TRACING_SAMPLING:1.0}")) {
                malEchantillonnes.add(service.getKey());
            }
        }
        assertThat(sansTracing).as("ces services produisent des spans que personne ne collecte").isEmpty();
        assertThat(malEchantillonnes).as("ces services echantillonnent au defaut de 10 %").isEmpty();
    }

    @Test
    @DisplayName("chaque service active l'observation du template ET du listener")
    void everyServiceObservesBothSidesOfKafka() throws Exception {
        List<String> incomplets = new ArrayList<>();
        Path root = repositoryRoot();
        for (String module : serviceConfigurations().keySet()) {
            String yaml = withoutComments(Files.readString(
                    root.resolve(module).resolve("src/main/resources/application.yml"),
                    StandardCharsets.UTF_8));
            boolean template = yaml.contains("template:") && yaml.contains("observation-enabled: true");
            boolean listener = yaml.contains("listener:");
            // Les deux valent false par defaut. Celle du listener est la moitie qui compte :
            // sans elle, le traceparent du record n'est jamais EXTRAIT, et chaque service
            // demarre sa propre trace — cinq traces completes au lieu d'une saga.
            long observations = yaml.lines().filter(l -> l.contains("observation-enabled: true")).count();
            if (!template || !listener || observations < 2) {
                incomplets.add(module + " (observation-enabled: " + observations + ")");
            }
        }
        assertThat(incomplets)
                .as("ces services n'observent qu'un cote du broker, donc coupent la trace")
                .isEmpty();
    }

    @Test
    @DisplayName("tout template et toute fabrique de conteneur construits a la main sont observes")
    void everyHandBuiltKafkaBeanIsObserved() throws Exception {
        // Meme forme que le garde-fou des metriques, et pour la meme raison : la propriete de Boot
        // ne vaut QUE pour les beans de Boot. Les listeners de ce depot passent tous par les
        // fabriques construites ici, donc `spring.kafka.listener.observation-enabled` ne les
        // atteint pas — le reglage est pose, le contexte demarre, et la trace se coupe quand meme.
        List<Path> suspects = new ArrayList<>();
        for (Path source : mainSources()) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            boolean batit = text.contains("new KafkaTemplate")
                    || text.contains("new ConcurrentKafkaListenerContainerFactory");
            if (batit && text.contains("@Configuration")) {
                suspects.add(source);
            }
        }
        assertThat(suspects).as("aucune classe de configuration ne batit de bean Kafka : chemin faux ?")
                .isNotEmpty();

        // WHY un compte PAR TYPE de bean, et non la presence d'un appel. Deux pieges, tous deux
        // payes ici par sabotage avant d'etre contournes. (1) Chercher `observeContainer(` reste
        // vrai apres avoir supprime tous ses appels, puisque la methode est DECLAREE dans le
        // meme fichier — le garde-fou garderait sa propre methode d'assistance, exactement le
        // defaut de P11-T3 joue a l'envers. (2) Additionner les deux familles d'appels ne mord
        // pas non plus : le CORPS d'`observeContainer` appelle lui-meme
        // `TemplateObservability.enable(`, donc retirer un appel sur quatre laissait le total
        // juste. D'ou l'appariement : un `observeContainer(factory` par fabrique, un
        // `enable(template` par template — la forme de l'argument distingue l'appel du corps.
        List<String> muets = new ArrayList<>();
        for (Path source : suspects) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            long templates = compte(text, "new KafkaTemplate<>(");
            long templatesObserves = compte(text, "enable(template");
            long fabriques = compte(text, "new ConcurrentKafkaListenerContainerFactory<>()");
            long fabriquesObservees = compte(text, "observeContainer(factory");
            if (templatesObserves < templates || fabriquesObservees < fabriques) {
                muets.add(repositoryRoot().relativize(source).toString()
                        + " (templates " + templatesObserves + "/" + templates
                        + ", fabriques " + fabriquesObservees + "/" + fabriques + ")");
            }
        }
        assertThat(muets).as("ces beans Kafka ne posent ni ne lisent de traceparent").isEmpty();
    }

    /**
     * Les blocs de texte entre guillemets triples du fichier, soit une instruction SQL chacun.
     *
     * <p>Les decouper est ce qui permet d'exiger la colonne <b>dans chaque lecture</b>, plutot
     * que quelque part dans le fichier.
     */
    private static List<String> instructionsSql(String source) {
        List<String> blocs = new ArrayList<>();
        String[] parts = source.split("\"\"\"", -1);
        for (int i = 1; i < parts.length; i += 2) {
            blocs.add(parts[i]);
        }
        return blocs;
    }

    /** Les lignes de code — commentaires exclus — qui contiennent {@code aiguille}. */
    private static long compte(String source, String aiguille) {
        return source.lines()
                .map(String::strip)
                .filter(line -> !line.startsWith("//") && !line.startsWith("*")
                        && !line.startsWith("/*"))
                .filter(line -> line.contains(aiguille))
                .count();
    }

    @Test
    @DisplayName("l'outbox transporte le contexte de trace de bout en bout")
    void theOutboxCarriesTheTraceContext() throws Exception {
        Path outbox = repositoryRoot().resolve("common-kafka/src/main/java/com/formation/eda/kafka/outbox");

        // La colonne existe, et dans une migration PARTAGEE : les six services lisent la meme table.
        Path migration = repositoryRoot().resolve(
                "common-kafka/src/main/resources/db/migration/shared/V3__outbox_traceparent.sql");
        assertThat(Files.isRegularFile(migration)).as("la migration de la colonne manque").isTrue();
        assertThat(Files.readString(migration, StandardCharsets.UTF_8))
                .contains("add column traceparent");

        // Le SQL : l'INSERT l'ecrit, et les DEUX lectures la ramenent. Oublier une seule des deux
        // lectures ne casse RIEN de visible — la publication marche, elle perd juste son parent,
        // donc la saga se scinde en deux traces a partir de ce chemin-la.
        // WHY une assertion par instruction, et non un compte global : le fichier nomme aussi la
        // colonne dans `.param(record.traceparent())`, donc un seuil « au moins trois » reste
        // satisfait quand une des deux lectures la perd — sabotage passe au vert avant correction.
        String repository = Files.readString(outbox.resolve("JdbcOutboxRepository.java"),
                StandardCharsets.UTF_8);
        List<String> projections = new ArrayList<>();
        for (String instruction : instructionsSql(repository)) {
            // Les instructions qui transportent une LIGNE d'outbox entiere, reconnues a leur
            // projection et non a une liste de noms : un `delete from outbox` ou un compte n'ont
            // aucune raison de nommer la colonne, et les inclure ferait echouer le garde-fou sur
            // du code sain.
            if (instruction.contains("aggregate_sequence") && instruction.contains("payload")) {
                projections.add(instruction);
            }
        }
        assertThat(projections).as("aucune instruction ne transporte de ligne d'outbox : chemin faux ?")
                .hasSizeGreaterThanOrEqualTo(3);
        for (String projection : projections) {
            assertThat(projection)
                    .as("cette instruction SQL transporte une ligne d'outbox sans son contexte")
                    .contains("traceparent");
        }

        // La capture est a l'ECRITURE (seul moment ou le span metier est actif) et la restauration
        // a la PUBLICATION (ou plus aucun span ne l'est). Inverser les deux donnerait une trace
        // syntaxiquement correcte et semantiquement vide.
        assertThat(Files.readString(outbox.resolve("OutboxWriter.java"), StandardCharsets.UTF_8))
                .as("la capture doit avoir lieu dans la transaction metier")
                .contains("currentTraceparent()");
        assertThat(Files.readString(outbox.resolve("TransactionalOutboxRowPublisher.java"),
                StandardCharsets.UTF_8))
                .as("la publication doit s'executer sous le contexte capture")
                .contains("publishWithin(row.traceparent()");
    }

    @Test
    @DisplayName("un contexte absent n'est pas une chaine vide")
    void anAbsentContextStaysNull() {
        // Meme contrat que le causationId absent : « pas de trace » et « trace inconnue » ne sont
        // pas la meme chose. Une colonne vide se lirait comme la seconde, et le filtre « sans
        // contexte » qui isole les lignes anterieures a P11-T4 cesserait de fonctionner.
        TracePropagation disabled = TracePropagation.disabled();
        assertThat(disabled.currentTraceparent()).isNull();

        // Et sans contexte, la publication doit quand meme avoir lieu : une ligne ecrite avant
        // cette tache, ou dont la trace n'a pas ete echantillonnee, se publie normalement.
        boolean[] publie = {false};
        disabled.publishWithin(null, () -> publie[0] = true);
        assertThat(publie[0]).as("une ligne sans contexte doit tout de meme partir").isTrue();
    }
}
