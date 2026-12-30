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
public class ObservabilityWiringTest {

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

    @Test
    @DisplayName("chaque service expose est collecte par prometheus, et aucune cible n'est morte")
    void everyServiceIsScrapedByPrometheus() throws Exception {
        Map<String, String> ports = servicePorts();
        assertThat(ports).hasSizeGreaterThanOrEqualTo(MINIMUM_SERVICES);
        // Commentaires retires : un commentaire de prometheus.yml cite « host.docker.internal:8091 »
        // pour expliquer l'etiquette `instance`, et satisferait donc a lui seul la verification de
        // la cible d'order-service. Defaut trouve par sabotage sur AlertingRulesTest, meme cause.
        String scrapeConfig = AlertingRulesTest.withoutComments(Files.readString(
                repositoryRoot().resolve("infra/prometheus/prometheus.yml"), StandardCharsets.UTF_8));

        List<String> missing = new ArrayList<>();
        for (Map.Entry<String, String> service : ports.entrySet()) {
            // Les deux moities de la declaration : la cible ET son etiquette. Une cible sans
            // etiquette collecte bien, mais toutes les legendes du dashboard portent alors
            // « host.docker.internal:8094 » — exact, illisible, donc jamais regarde.
            boolean target = scrapeConfig.contains("host.docker.internal:" + service.getValue());
            boolean label = scrapeConfig.contains("service: " + service.getKey());
            if (!target || !label) {
                missing.add(service.getKey() + ":" + service.getValue()
                        + " (cible=" + target + ", etiquette=" + label + ")");
            }
        }
        // WHY ce test : prometheus.yml est une SECONDE declaration de la liste des services, a
        // cote des application.yml. Les deux scripts de creation de topics avaient deja diverge
        // ainsi pendant quatre taches — un topic present dans le .sh, absent du .ps1 — et le
        // symptome n'arrive qu'a l'usage. Un septieme service ajoute en phase 12 n'echouerait
        // nulle part : il serait simplement invisible.
        assertThat(missing).as("services exposes mais non collectes").isEmpty();

        List<String> dead = new ArrayList<>();
        for (String declared : scrapeConfig.split("\\R")) {
            java.util.regex.Matcher m = java.util.regex.Pattern
                    .compile("service: ([a-z-]+)").matcher(declared.strip());
            if (m.find() && !ports.containsKey(m.group(1))) {
                dead.add(m.group(1));
            }
        }
        // Et le sens inverse : une cible qui ne correspond a aucun module reste `down` pour
        // toujours. Elle ne derange personne — sauf l'alerte « un service est tombe » de P11-T3,
        // qui serait alors vraie en permanence, donc ignoree.
        assertThat(dead).as("cibles declarees sans module correspondant").isEmpty();
    }

    @Test
    @DisplayName("le fichier du dashboard reste la source de verite")
    void theDashboardFileStaysAuthoritative() throws Exception {
        // Sans retirer les commentaires, ce test gardait sa propre explication : le commentaire
        // qui justifie `allowUiUpdates: false` contient la chaine cherchee, donc un passage du
        // reglage a `true` seul serait passe inapercu. Le sabotage de P11-T2 n'avait rien vu de
        // ce trou parce qu'il remplacait TOUTES les occurrences, commentaire compris.
        String provider = AlertingRulesTest.withoutComments(Files.readString(
                repositoryRoot().resolve("infra/grafana/provisioning/dashboards/dashboards.yml"),
                StandardCharsets.UTF_8));

        // WHY cette assertion, qui a l'air d'epingler une preference : a `true`, Grafana cesse de
        // considerer le dashboard comme provisionne — pour ne pas ecraser les retouches faites a
        // la souris — et ne relit donc PLUS le fichier. Mesure faite pendant P11-T2 : la premiere
        // version a ete importee au demarrage, les deux corrections suivantes du JSON n'ont jamais
        // ete servies, et aucun log ne l'a signale. On croit editer un dashboard alors qu'on edite
        // un fichier que plus personne ne lit. Le dashboard etant versionne dans le depot, le
        // fichier doit gagner.
        assertThat(provider)
                .as("allowUiUpdates a true coupe silencieusement la relecture du fichier")
                .contains("allowUiUpdates: false");
    }

    @Test
    @DisplayName("chaque panneau du dashboard vise la source de donnees provisionnee")
    void everyDashboardPanelTargetsTheProvisionedDatasource() throws Exception {
        Path root = repositoryRoot();
        String datasource = Files.readString(
                root.resolve("infra/grafana/provisioning/datasources/prometheus.yml"),
                StandardCharsets.UTF_8);
        String uid = valueOf(datasource, "uid:");
        assertThat(uid).as("la source de donnees doit figer son uid").isNotNull();

        List<Path> dashboards;
        try (Stream<Path> files = Files.list(root.resolve("infra/grafana/dashboards"))) {
            dashboards = files.filter(path -> path.toString().endsWith(".json")).sorted().toList();
        }
        assertThat(dashboards).as("aucun dashboard : chemin faux ?").isNotEmpty();

        List<String> wrong = new ArrayList<>();
        for (Path dashboard : dashboards) {
            String text = Files.readString(dashboard, StandardCharsets.UTF_8);
            java.util.regex.Matcher m = java.util.regex.Pattern
                    .compile("\"uid\"\\s*:\\s*\"([^\"]+)\"").matcher(text);
            while (m.find()) {
                // L'uid du dashboard lui-meme n'est pas celui d'une source de donnees.
                if (!m.group(1).equals(uid) && !text.contains("\"uid\": \"" + m.group(1) + "\",")) {
                    wrong.add(dashboard.getFileName() + " -> " + m.group(1));
                }
            }
            assertThat(text).as("%s ne reference aucune source de donnees", dashboard.getFileName())
                    .contains("\"uid\": \"" + uid + "\"");
        }
        // Un uid qui ne correspond a rien ne casse ni le demarrage ni le provisionnement : les
        // panneaux affichent « datasource not found » dans le navigateur, et nulle part ailleurs.
        assertThat(wrong).as("panneaux visant une source de donnees inconnue").isEmpty();
    }

    // ---------------------------------------------------------------- outils

    /** Le bloc {@code management:} de chaque service, par nom de module. */
    public static Map<String, String> serviceConfigurations() throws IOException {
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

    /**
     * Le port HTTP de chaque service qui expose un actuator, par nom de module.
     *
     * <p>Derive des memes fichiers que {@link #serviceConfigurations()} : la liste des services a
     * collecter n'est donc pas une liste, c'est une consequence.
     */
    private static Map<String, String> servicePorts() throws IOException {
        Map<String, String> ports = new LinkedHashMap<>();
        Path root = repositoryRoot();
        for (String module : serviceConfigurations().keySet()) {
            String text = Files.readString(root.resolve(module)
                    .resolve("src/main/resources/application.yml"), StandardCharsets.UTF_8);
            java.util.regex.Matcher m = java.util.regex.Pattern
                    .compile("port: \\$\\{SERVER_PORT:(\\d+)}").matcher(text);
            if (m.find()) {
                ports.put(module, m.group(1));
            }
        }
        return ports;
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

    public static List<Path> mainSources() throws IOException {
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

    public static Path repositoryRoot() {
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
