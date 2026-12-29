package com.formation.eda.kafka.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le cablage de l'observabilite, verifie sur les FICHIERS et non sur une liste tenue a la main
 * (P11-T1).
 *
 * <p><b>Pourquoi un test de fichiers plutot que six contextes Spring.</b> Ce qui est garde ici est
 * une <b>configuration</b>, et une configuration ne se compile pas : une cle mal placee ou absente
 * ne provoque aucune erreur, seulement un 404 a la premiere collecte — c'est-a-dire le jour ou on
 * en a besoin. Monter les six contextes pour lire six proprietes couterait plusieurs minutes de
 * build ; lire les six fichiers en coute zero, et couvre un septieme service ajoute demain sans une
 * ligne de plus.
 */
@DisplayName("le cablage de l'observabilite")
class ObservabilityWiringTest {

    /**
     * Plancher de services explores.
     *
     * <p>WHY : un chemin faux rendrait la boucle vide, donc le test vert — le defaut exact de la
     * constante {@code LISTENED_STAGES} de la phase 7 et de l'ancien {@code SchemaCoherenceTest}.
     * Six services exposent aujourd'hui un actuator ; le plancher les exige tous.
     */
    private static final int MINIMUM_SERVICES = 6;

    @Test
    @DisplayName("chaque service expose le point de collecte prometheus")
    void everyServiceExposesThePrometheusEndpoint() throws Exception {
        Map<String, String> configurations = serviceConfigurations();
        assertThat(configurations).hasSizeGreaterThanOrEqualTo(MINIMUM_SERVICES);

        List<String> missing = new ArrayList<>();
        for (Map.Entry<String, String> service : configurations.entrySet()) {
            String include = valueOf(service.getValue(), "include:");
            if (include == null || !include.contains("prometheus")) {
                missing.add(service.getKey() + " -> " + include);
            }
        }
        assertThat(missing)
                .as("un endpoint absent de la liste d'exposition rend 404 a la collecte, sans "
                        + "qu'aucun demarrage ne signale quoi que ce soit")
                .isEmpty();
    }

    @Test
    @DisplayName("chaque service etiquette ses metriques avec son nom")
    void everyServiceTagsItsMetricsWithItsName() throws Exception {
        List<String> missing = new ArrayList<>();
        for (Map.Entry<String, String> service : serviceConfigurations().entrySet()) {
            String tag = valueOf(service.getValue(), "application:");
            if (tag == null || !tag.contains("${spring.application.name}")) {
                missing.add(service.getKey() + " -> " + tag);
            }
        }
        // Les six services exposent les MEMES noms de metriques. Sans etiquette d'origine, une
        // somme Prometheus les melange, et un lag qui explose chez un seul disparait dans la
        // moyenne des six — une metrique qui ment plutot qu'une metrique qui manque.
        assertThat(missing).as("services sans tag d'origine sur leurs metriques").isEmpty();
    }

    @Test
    @DisplayName("toute fabrique de producteur construite a la main est instrumentee")
    void everyHandBuiltProducerFactoryIsInstrumented() throws Exception {
        List<Path> configurationClasses = new ArrayList<>();
        for (Path source : mainSources()) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            // WHY la restriction aux @Configuration, derivee du fichier et non d'une liste : les
            // controleurs de laboratoire construisent eux aussi des fabriques, mais PAR REQUETE et
            // jetables. Les instrumenter ferait exploser la cardinalite des etiquettes — un
            // client.id par appel. La distinction est un FAIT du code, pas une exception declaree.
            if (text.contains("new DefaultKafkaProducerFactory") && text.contains("@Configuration")) {
                configurationClasses.add(source);
            }
        }
        assertThat(configurationClasses)
                .as("aucune classe de configuration ne construit de fabrique : chemin faux ?")
                .isNotEmpty();

        List<String> uninstrumented = new ArrayList<>();
        for (Path source : configurationClasses) {
            String text = Files.readString(source, StandardCharsets.UTF_8);
            if (!text.contains("ProducerFactoryMetrics.instrument(")) {
                uninstrumented.add(repositoryRoot().relativize(source).toString());
            }
        }
        // Boot n'instrumente que SA fabrique : son DefaultKafkaProducerFactoryCustomizer n'est
        // applique qu'a elle. Une fabrique construite a la main n'a donc aucune metrique de
        // client — et rien ne le signale, les metriques absentes ne levant pas.
        assertThat(uninstrumented)
                .as("ces fabriques publient sans aucune metrique de client Kafka")
                .isEmpty();
    }

    @Test
    @DisplayName("rien ne rattrape une etiquette posee a moitie : le registre l'ACCEPTE")
    void prometheusAcceptsTwoMetersOfTheSameNameWithDifferentTagKeys() {
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        Counter.builder("kafka.producer.record.send.total").tag("client.id", "a")
                .register(registry).increment();
        Counter.builder("kafka.producer.record.send.total").tag("client.id", "b")
                .tag("factory", "outbox").register(registry).increment();

        // WHY ce test, qui ne porte sur aucun code du depot : il JUSTIFIE une convention, et il a
        // ete ecrit a l'envers. L'hypothese de depart etait qu'un registre Prometheus REFUSE deux
        // meters de meme nom aux cles de tags differentes — c'est vrai de l'ancien client
        // simpleclient, et c'etait le pretexte tout trouve pour ne pas etiqueter les fabriques
        // instrumentees a la main. Mesure faite avant d'y croire : le registre accepte, et la
        // collecte rend les deux series. Donc rien n'empeche d'ajouter un tag a la moitie des
        // producteurs — et une requete « sum by (factory) » comptera alors les producteurs de Boot
        // dans une etiquette vide, sans qu'aucune erreur n'apparaisse jamais. La coherence des
        // etiquettes est une discipline, pas une garantie : d'ou le choix de n'en ajouter AUCUN et
        // de distinguer les producteurs par leur client.id, qui est un reglage Kafka.
        String scrape = registry.scrape();
        assertThat(scrape.lines().filter(l -> l.startsWith("kafka_producer_record_send_total")))
                .as("les deux series coexistent, aux etiquettes incoherentes")
                .hasSize(2);
    }

    // ---------------------------------------------------------------- outils

    /** Le bloc {@code management:} de chaque service, par nom de module. */
    private static Map<String, String> serviceConfigurations() throws IOException {
        Map<String, String> configurations = new LinkedHashMap<>();
        Path root = repositoryRoot();
        try (Stream<Path> modules = Files.list(root)) {
            for (Path module : modules.filter(Files::isDirectory).sorted().toList()) {
                Path yaml = module.resolve("src/main/resources/application.yml");
                if (!Files.isRegularFile(yaml)) {
                    continue;
                }
                String text = Files.readString(yaml, StandardCharsets.UTF_8);
                int start = text.indexOf("management:");
                if (start >= 0) {
                    configurations.put(module.getFileName().toString(), text.substring(start));
                }
            }
        }
        return configurations;
    }

    /** La valeur qui suit une cle YAML, sans analyser le document. */
    private static String valueOf(String block, String key) {
        for (String line : block.split("\\R")) {
            String trimmed = line.strip();
            if (trimmed.startsWith(key)) {
                return trimmed.substring(key.length()).strip();
            }
        }
        return null;
    }

    private static List<Path> mainSources() throws IOException {
        List<Path> files = new ArrayList<>();
        try (Stream<Path> modules = Files.list(repositoryRoot())) {
            for (Path module : modules.filter(Files::isDirectory).toList()) {
                Path sources = module.resolve("src/main/java");
                if (!Files.isDirectory(sources)) {
                    continue;
                }
                try (Stream<Path> walk = Files.walk(sources)) {
                    walk.filter(path -> path.toString().endsWith(".java")).forEach(files::add);
                }
            }
        }
        return files;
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
}
