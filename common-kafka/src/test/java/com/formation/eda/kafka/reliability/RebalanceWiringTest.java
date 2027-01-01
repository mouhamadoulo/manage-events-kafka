package com.formation.eda.kafka.reliability;

import com.formation.eda.kafka.observability.AlertingRulesTest;
import com.formation.eda.kafka.observability.ObservabilityWiringTest;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous du rebalancing (P12-T3).
 *
 * <p>Trois faits que rien d'autre ne garde, parce qu'aucun ne se compile.
 *
 * <p><b>1. La concurrency est inerte sans un appel explicite.</b> Boot ne l'applique qu'a SA
 * fabrique de conteneurs ; les deux de ce depot sont construites par {@code new}. Meme decoupage
 * que les metriques de producteur (P11-T1) et l'extraction du contexte de trace (P11-T4) : le
 * reglage existe, Boot le lit, il ne touche pas ce service. Le defaut ne leve pas — un
 * {@code Integer} nul teste par {@code ifnull} laisse simplement un conteneur a un thread.
 *
 * <p><b>2. Le defaut de Kafka elit RangeAssignor.</b> {@code partition.assignment.strategy} vaut
 * {@code [RangeAssignor, CooperativeStickyAssignor]} et le groupe choisit le premier commun a
 * tous ses membres : donc un rebalancing EAGER. La liste par defaut se lit « le cooperatif est
 * disponible » et ne l'active pas. Laisser {@code RangeAssignor} dans la valeur explicite
 * reproduirait donc exactement le defaut qu'on croyait corriger.
 *
 * <p><b>3. Le cooperatif a DEUX cles.</b> Son second tour attend le prochain battement de coeur :
 * a {@code heartbeat.interval.ms} laisse a 3 000, il coute 3,4 fois plus cher que l'eager ; a
 * 500, 1,6 fois moins. Poser la strategie seule fait l'inverse de ce qu'on cherche.
 *
 * <p>Les aiguilles de lecture de source sont choisies pour ne PAS etre satisfaites par la
 * declaration de la methode qu'elles cherchent, ni par un commentaire : le piege a ete paye en
 * P11-T3 (un garde-fou satisfait par son propre commentaire), en P11-T4 (par la declaration de sa
 * methode d'assistance) et en P11-T6 (par une ligne voisine sans rapport).
 */
class RebalanceWiringTest {

    private static final String STRATEGY_KEY = "partition.assignment.strategy";
    private static final String HEARTBEAT_KEY = "heartbeat.interval.ms";

    /** Au-dela, le second tour du rebalancing cooperatif coute plus cher que l'eager entier. */
    private static final int HEARTBEAT_CEILING_MS = 1000;

    @Test
    @DisplayName("le defaut de Kafka elit RangeAssignor, malgre la presence du cooperatif")
    void theKafkaDefaultElectsRangeAssignor() {
        Map<String, Object> minimal = new HashMap<>();
        minimal.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        minimal.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        minimal.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        List<?> strategies = (List<?>) new ConsumerConfig(minimal).values().get(STRATEGY_KEY);

        // Le fait sur lequel repose toute cette tache : le cooperatif est dans la liste, et il
        // n'est pas elu, parce que le groupe prend le PREMIER commun a tous ses membres.
        assertThat(strategies).hasSize(2);
        assertThat(strategies.get(0)).isEqualTo(RangeAssignor.class);
        assertThat(strategies.get(1)).isEqualTo(CooperativeStickyAssignor.class);
    }

    @Test
    @DisplayName("toute fabrique de conteneurs construite a la main recoit la concurrency")
    void everyHandBuiltContainerFactoryAppliesConcurrency() throws Exception {
        List<String> silent = new ArrayList<>();
        int factories = 0;
        for (Path source : ObservabilityWiringTest.mainSources()) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            if (!text.contains("new ConcurrentKafkaListenerContainerFactory")
                    || !text.contains("@Configuration")) {
                continue;
            }
            // On apparie par BEAN CONSTRUIT, pas par fichier : un fichier qui en construit deux et
            // n'en regle qu'une passerait un simple contains(). Et l'aiguille porte l'argument
            // (« (factory »), ce que la DECLARATION de la methode n'ecrit pas — elle coupe la
            // ligne apres la parenthese. C'est ce detail qui a manque en P11-T4.
            int built = count(text, "new ConcurrentKafkaListenerContainerFactory");
            int wired = count(text, "applyConcurrency(factory");
            factories += built;
            if (wired < built) {
                silent.add("%s : %d fabriques, %d reglees"
                        .formatted(relative(source), built, wired));
            }
        }
        assertThat(factories)
                .as("aucune fabrique construite a la main : chemin de lecture faux ?")
                .isPositive();
        assertThat(silent)
                .as("ces conteneurs tourneraient a un thread, quel que soit le nombre de "
                        + "partitions, et rien ne le signalerait")
                .isEmpty();
    }

    @Test
    @DisplayName("chaque service de la saga declare les cinq reglages de rebalancing")
    void everySagaServiceDeclaresTheRebalanceSettings() throws Exception {
        Map<Path, String> services = sagaConfigurations();
        assertThat(services)
                .as("aucun service n'importe la fiabilite : chemin de lecture faux ?")
                .isNotEmpty();

        List<String> incomplete = new ArrayList<>();
        for (Map.Entry<Path, String> service : services.entrySet()) {
            String yaml = AlertingRulesTest.withoutComments(service.getValue());
            for (String key : List.of("concurrency:", STRATEGY_KEY, HEARTBEAT_KEY,
                    "max.poll.interval.ms", "max.poll.records")) {
                if (!yaml.contains(key)) {
                    incomplete.add(relative(service.getKey()) + " : " + key + " absent");
                }
            }
        }
        assertThat(incomplete).isEmpty();
    }

    @Test
    @DisplayName("la strategie declaree est le cooperatif SEUL : Range en tete serait elu")
    void theDeclaredStrategyLeavesNoRangeAssignor() throws Exception {
        List<String> wrong = new ArrayList<>();
        for (Map.Entry<Path, String> service : sagaConfigurations().entrySet()) {
            String value = valueOfKey(service.getValue(), STRATEGY_KEY);
            if (value == null) {
                continue;
            }
            if (!value.contains(CooperativeStickyAssignor.class.getSimpleName())) {
                wrong.add(relative(service.getKey()) + " : cooperatif absent (" + value + ")");
            }
            // Le piege entier de la tache tient dans cette ligne : une valeur explicite qui
            // reproduit la liste par defaut ne change rien du tout.
            if (value.contains(RangeAssignor.class.getSimpleName())) {
                wrong.add(relative(service.getKey()) + " : RangeAssignor present, donc elu");
            }
        }
        assertThat(wrong).isEmpty();
    }

    @Test
    @DisplayName("le battement de coeur est assez court pour le second tour du cooperatif")
    void theHeartbeatIsShortEnoughForTheSecondRound() throws Exception {
        List<String> tooSlow = new ArrayList<>();
        for (Map.Entry<Path, String> service : sagaConfigurations().entrySet()) {
            Integer heartbeat = millisecondsOf(valueOfKey(service.getValue(), HEARTBEAT_KEY));
            if (heartbeat == null || heartbeat > HEARTBEAT_CEILING_MS) {
                tooSlow.add(relative(service.getKey()) + " : " + heartbeat + " ms");
            }
        }
        // Mesure du 2026-12-31 sur 9 partitions et 2 instances : a 3 000 ms (le defaut), chaque
        // partition deplacee reste orpheline 3 047 ms, soit un cout cumule de 9 169 partition x ms
        // contre 2 734 pour l'eager. A 500 ms : 556 ms et 1 672. Le cooperatif n'est donc meilleur
        // que si cette cle l'accompagne.
        assertThat(tooSlow)
                .as("le cooperatif coute alors plus cher que l'eager qu'il remplace")
                .isEmpty();
    }

    @Test
    @DisplayName("la rafale du laboratoire pose les headers de contrat")
    void theBurstEndpointPostsTheContractHeaders() throws Exception {
        Path controller = ObservabilityWiringTest.repositoryRoot().resolve(
                "order-service/src/main/java/com/formation/eda/order/api/LabProducerController.java");
        String text = Files.readString(controller, StandardCharsets.UTF_8);

        // Avant P12-T3, /burst appelait template.send(topic, cle, evenement) : 5 000 records sans
        // un seul header, donc traites SANS deduplication, et 46 fois plus vite que la normale
        // faute d'aller-retour en base — sur exactement la grandeur que max.poll.interval.ms doit
        // couvrir. L'instrument de mesure du dimensionnement mentait sur le dimensionnement.
        assertThat(text)
                .as("un send sans ProducerRecord ne porte aucun header de contrat")
                .doesNotContain("template.send(Topics.");
        assertThat(count(text, "contractRecord("))
                .as("les deux endpoints doivent passer par la meme construction")
                .isGreaterThanOrEqualTo(3);
    }

    @Test
    @DisplayName("le service Streams regle son parallelisme par SA cle, et pas par l'assignor")
    void theStreamsServiceSetsItsOwnParallelism() throws Exception {
        Path yaml = ObservabilityWiringTest.repositoryRoot()
                .resolve("analytics-service/src/main/resources/application.yml");
        String text = AlertingRulesTest.withoutComments(
                Files.readString(yaml, StandardCharsets.UTF_8));

        // spring.kafka.listener.concurrency n'a aucun effet sur Kafka Streams : le moteur ne lit
        // pas la configuration de spring-kafka.
        assertThat(text)
                .as("le parallelisme d'une topologie Streams vient de num.stream.threads")
                .contains("num.stream.threads");
        // Et poser la strategie ici serait pire qu'inutile : StreamsConfig l'ECRASE par son
        // StreamsPartitionAssignor (verifie au bytecode de kafka-streams 4.4.0), donc la valeur
        // serait ignoree en silence — exactement le genre de reglage inerte que ce fichier existe
        // pour interdire.
        assertThat(text)
                .as("Streams ecrase cette cle : l'ecrire ferait croire a un reglage")
                .doesNotContain(STRATEGY_KEY);
    }

    // ------------------------------------------------------------------------------------

    /** Les services dont la configuration importe la fiabilite : derive du code, pas d'une liste. */
    private static Map<Path, String> sagaConfigurations() throws IOException {
        Map<Path, String> found = new java.util.LinkedHashMap<>();
        Path root = ObservabilityWiringTest.repositoryRoot();
        try (Stream<Path> modules = Files.list(root)) {
            for (Path module : modules.filter(Files::isDirectory).toList()) {
                Path sources = module.resolve("src/main/java");
                Path yaml = module.resolve("src/main/resources/application.yml");
                if (!Files.isDirectory(sources) || !Files.isRegularFile(yaml)) {
                    continue;
                }
                boolean imports;
                try (Stream<Path> walk = Files.walk(sources)) {
                    imports = walk.filter(path -> path.toString().endsWith(".java"))
                            .anyMatch(RebalanceWiringTest::importsReliability);
                }
                if (imports) {
                    found.put(yaml, Files.readString(yaml, StandardCharsets.UTF_8));
                }
            }
        }
        return found;
    }

    private static boolean importsReliability(Path source) {
        try {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            return text.contains("ConsumerReliabilityConfiguration") && text.contains("@Import");
        }
        catch (IOException unreadable) {
            return false;
        }
    }

    /** Valeur brute d'une cle YAML, commentaires retires, placeholders compris. */
    private static String valueOfKey(String yaml, String key) {
        for (String line : AlertingRulesTest.withoutComments(yaml).split("\\R")) {
            String trimmed = line.strip();
            if (trimmed.startsWith(key + ":")) {
                return trimmed.substring(key.length() + 1).strip();
            }
        }
        return null;
    }

    /** Rend la valeur d'un {@code ${CLE:defaut}} ou d'un nombre nu. */
    private static Integer millisecondsOf(String raw) {
        if (raw == null) {
            return null;
        }
        String value = raw;
        if (value.startsWith("${")) {
            int colon = value.indexOf(':');
            int brace = value.lastIndexOf('}');
            if (colon < 0 || brace < colon) {
                return null;
            }
            value = value.substring(colon + 1, brace);
        }
        try {
            return Integer.valueOf(value.strip());
        }
        catch (NumberFormatException notANumber) {
            return null;
        }
    }

    private static int count(String text, String needle) {
        int seen = 0;
        int at = text.indexOf(needle);
        while (at >= 0) {
            seen++;
            at = text.indexOf(needle, at + needle.length());
        }
        return seen;
    }

    private static String relative(Path path) {
        return ObservabilityWiringTest.repositoryRoot().relativize(path).toString()
                .replace('\\', '/');
    }
}
