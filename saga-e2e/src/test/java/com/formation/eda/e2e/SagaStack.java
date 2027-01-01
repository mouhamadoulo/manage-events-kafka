package com.formation.eda.e2e;

import com.formation.eda.kafka.containers.IntegrationStack;
import com.formation.eda.kafka.security.ApiSecurityConfiguration;
import com.formation.eda.kafka.json.SchemaCatalog;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import java.io.IOException;
import java.net.ServerSocket;
import java.security.SecureRandom;
import java.util.Base64;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.awaitility.Awaitility.await;

/**
 * Les quatre participants de la saga, lances comme quatre PROCESSUS (P10-T5).
 *
 * <p><b>Pourquoi des processus, et non quatre contextes Spring dans la JVM du test.</b> C'est la
 * premiere version qui a ete ecrite, et elle a echoue d'une facon qui merite d'etre connue : les
 * quatre services, declares comme dependances, mettent leur {@code application.yml} au <b>meme
 * chemin de classpath</b>. Un seul est donc visible, et les quatre contextes ont lu la
 * configuration d'<i>order-service</i> — meme nom d'application, memes emplacements Flyway, meme
 * port. Les migrations d'order-service sont parties dans la base <i>payments</i>, et le seul
 * symptome visible a ete un « Port 8091 is already in use » sur le quatrieme demarrage, qui ne
 * designe ni la configuration ni le classpath. Quatre services dans une JVM ne sont donc pas
 * quatre services : ils ne peuvent pas l'etre, puisque leur configuration se confond.
 *
 * <p>Quatre processus, eux, ont chacun leur classpath, leur configuration et leurs threads — c'est
 * ce qui tourne en production, et c'est la seule forme ou « de bout en bout » veut dire quelque
 * chose. C'est aussi ce qui justifie le {@code classifier=exec} pose sur le plugin Boot : il faut
 * a la fois un jar executable et un jar ordinaire, puisque ce module compile contre les classes
 * des services.
 *
 * <p><b>Ce que ce socle reproduit de la production.</b>
 * <ul>
 *   <li><b>Une base par service</b>, comme {@code infra/postgres/init-databases.sh} : partager une
 *       base rendrait une jointure possible entre services, donc prouverait une architecture qui
 *       n'est pas celle qui tourne ;</li>
 *   <li><b>les schemas enregistres a la main</b> dans un vrai registre, topics derives compris
 *       ({@code .retry-1}, {@code .retry-2}, {@code .dlt}) : avec {@code TopicRecordNameStrategy}
 *       le nom du topic fait partie du sujet, donc un report vers un etage de retry echouerait a
 *       la publication sans ces enregistrements ;</li>
 *   <li><b>chaque port lie a 127.0.0.1</b> ({@code server.address}), comme l'exige CLAUDE.md §1 :
 *       ces services ecrivent dans des topics metier sans authentification.</li>
 * </ul>
 */
final class SagaStack {

    static final String ORDER_DATABASE = "orders";
    static final String PAYMENT_DATABASE = "payments";
    static final String INVENTORY_DATABASE = "inventory";
    static final String SHIPPING_DATABASE = "shipping";

    /** Les suffixes de topic qui ont leur propre sujet, comme {@code register-schemas.ps1}. */
    private static final List<String> TOPIC_SUFFIXES = List.of("", ".retry-1", ".retry-2", ".dlt");

    private static final Duration BOOT_TIMEOUT = Duration.ofSeconds(120);

    private static final List<Process> PROCESSES = new ArrayList<>();

    private static int orderPort;

    private SagaStack() {
    }

    static synchronized void start() {
        if (!PROCESSES.isEmpty()) {
            return;
        }
        createDatabases();
        createTopics();
        registerSchemas();

        // Les participants d'abord, le demarreur de la saga ensuite. L'ordre n'est pas une
        // necessite — les consumers partent de `earliest` — mais il evite que la premiere commande
        // soit traitee par rattrapage, ce qui rendrait les traces moins lisibles.
        launch("payment-service", PAYMENT_DATABASE);
        launch("inventory-service", INVENTORY_DATABASE);
        launch("shipping-service", SHIPPING_DATABASE);
        orderPort = launch("order-service", ORDER_DATABASE);

        Runtime.getRuntime().addShutdownHook(new Thread(SagaStack::stop, "arret-saga-e2e"));
    }

    static synchronized void stop() {
        List<Process> running = new ArrayList<>(PROCESSES);
        PROCESSES.clear();
        running.reversed().forEach(Process::destroy);
        for (Process process : running) {
            try {
                if (!process.waitFor(20, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }
    }

    /** L'adresse HTTP d'order-service, seul point d'entree du scenario. */
    static String orderServiceUrl() {
        return "http://127.0.0.1:" + orderPort;
    }

    static JdbcClient jdbc(String database) {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(IntegrationStack.jdbcUrlFor(database));
        dataSource.setUsername(IntegrationStack.username());
        dataSource.setPassword(IntegrationStack.password());
        return JdbcClient.create(dataSource);
    }

    /**
     * Le secret de signature des six services pour la duree de ce test, tire une fois.
     *
     * <p>{@code SagaEndToEndIT} signe ses jetons avec cette meme constante : une seule declaration,
     * donc rien ne peut diverger entre ce que les services verifient et ce que le test frappe. La
     * version precedente recopiait le secret de laboratoire, et c'est precisement ce que la cle
     * tiree par poste rend impossible.
     */
    static final String JWT_SECRET = nouveauSecret();

    private static String nouveauSecret() {
        byte[] octets = new byte[32];
        new SecureRandom().nextBytes(octets);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(octets);
    }

    /** Lance un service et rend le port sur lequel il repond. */
    private static int launch(String module, String database) {
        int port = freePort();
        Path jar = executableJarOf(module);
        Path logFile = logDirectory().resolve(module + ".log");

        List<String> command = List.of(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", jar.toString(),
                "--spring.datasource.url=" + IntegrationStack.jdbcUrlFor(database),
                "--spring.datasource.username=" + IntegrationStack.username(),
                "--spring.datasource.password=" + IntegrationStack.password(),
                "--spring.kafka.bootstrap-servers=" + IntegrationStack.bootstrapServers(),
                "--spring.kafka.properties.schema.registry.url=" + IntegrationStack.registryUrl(),
                "--server.port=" + port,
                // Toujours la boucle locale (CLAUDE.md §1).
                "--server.address=127.0.0.1",
                // WHY passer le secret plutot que laisser le repli du laboratoire : ces six
                // processus sont de vrais jars, et le repli leur ferait lire le fichier
                // infra/secure/jwt-secret du POSTE — donc un test qui depend de l'etat de la
                // machine, et qui ECRIRAIT ce fichier s'il n'existe pas. Un secret tire pour la
                // duree du test eprouve en prime le chemin du secret configure.
                "--" + ApiSecurityConfiguration.SECRET_PROPERTY + "=" + JWT_SECRET,
                // L'outbox doit publier vite : la latence moyenne vaut la moitie de cet
                // intervalle, et c'est elle qui domine la duree de ce test.
                "--eda.outbox.poll-interval=200ms",
                "--spring.main.banner-mode=off");

        try {
            Process process = new ProcessBuilder(command)
                    .redirectErrorStream(true)
                    .redirectOutput(logFile.toFile())
                    .start();
            PROCESSES.add(process);
            awaitHealth(module, port, process, logFile);
            return port;
        }
        catch (IOException failure) {
            throw new IllegalStateException("lancement de " + module, failure);
        }
    }

    private static void awaitHealth(String module, int port, Process process, Path logFile) {
        HttpClient client = HttpClient.newHttpClient();
        URI health = URI.create("http://127.0.0.1:" + port + "/actuator/health");
        await().atMost(BOOT_TIMEOUT).pollInterval(Duration.ofMillis(500)).until(() -> {
            // WHY tester le processus AVANT la requete : un service mort ne repond pas, et
            // attendre 120 s une reponse qui ne viendra jamais ferait croire a une lenteur alors
            // que la cause est dans son journal.
            if (!process.isAlive()) {
                throw new IllegalStateException(module + " s'est arrete au demarrage (code "
                        + process.exitValue() + "), voir " + logFile);
            }
            try {
                HttpResponse<String> response = client.send(
                        HttpRequest.newBuilder(health).timeout(Duration.ofSeconds(2)).build(),
                        HttpResponse.BodyHandlers.ofString());
                return response.statusCode() == 200 && response.body().contains("\"UP\"");
            }
            catch (IOException notYet) {
                return false;
            }
        });
    }

    private static int freePort() {
        // WHY un port tire au sort plutot que celui de l'application.yml : le poste de
        // developpement fait justement tourner ces services sur 8091-8094, et le test ne doit ni
        // echouer a cause d'eux ni, pire, parler a l'un d'eux.
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
        catch (IOException failure) {
            throw new IllegalStateException("aucun port libre", failure);
        }
    }

    private static Path executableJarOf(String module) {
        Path target = repositoryRoot().resolve(module).resolve("target");
        try (Stream<Path> jars = Files.list(target)) {
            return jars.filter(path -> path.getFileName().toString().endsWith("-exec.jar"))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException(
                            "jar executable absent dans " + target
                                    + " — lancer ./mvnw install -DskipTests d'abord"));
        }
        catch (IOException unreadable) {
            throw new IllegalStateException("lecture de " + target, unreadable);
        }
    }

    private static Path logDirectory() {
        Path directory = Paths.get(System.getProperty("user.dir"), "target", "e2e-logs");
        try {
            Files.createDirectories(directory);
            return directory;
        }
        catch (IOException failure) {
            throw new IllegalStateException("creation de " + directory, failure);
        }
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
        throw new IllegalStateException("racine du depot introuvable");
    }

    private static boolean declaresModules(Path pom) {
        try {
            return Files.readString(pom).contains("<modules>");
        }
        catch (IOException unreadable) {
            return false;
        }
    }

    private static void createDatabases() {
        IntegrationStack.createDatabase(ORDER_DATABASE);
        IntegrationStack.createDatabase(PAYMENT_DATABASE);
        IntegrationStack.createDatabase(INVENTORY_DATABASE);
        IntegrationStack.createDatabase(SHIPPING_DATABASE);
    }

    private static void createTopics() {
        List<NewTopic> topics = new ArrayList<>();
        for (String topic : businessTopics()) {
            for (String suffix : TOPIC_SUFFIXES) {
                topics.add(new NewTopic(topic + suffix, 3, (short) 1));
            }
        }
        try (Admin admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                IntegrationStack.bootstrapServers()))) {
            admin.createTopics(topics).all().get();
        }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        catch (Exception failure) {
            throw new IllegalStateException("creation des topics", failure);
        }
    }

    private static void registerSchemas() {
        SchemaCatalog catalog = new SchemaCatalog();
        SchemaRegistryClient registry = new CachedSchemaRegistryClient(
                IntegrationStack.registryUrl(), 200, List.of(new JsonSchemaProvider()), null);
        try {
            for (String eventType : catalog.declaredEventTypes()) {
                String topic = catalog.topicFor(eventType);
                for (String suffix : TOPIC_SUFFIXES) {
                    registry.register(topic + suffix + "-" + eventType,
                            catalog.schemaFor(eventType));
                }
            }
        }
        catch (Exception failure) {
            throw new IllegalStateException("enregistrement des schemas", failure);
        }
    }

    /** Les topics de la saga, deduits du catalogue de schemas plutot que recopies. */
    private static List<String> businessTopics() {
        SchemaCatalog catalog = new SchemaCatalog();
        return catalog.declaredEventTypes().stream()
                .map(catalog::topicFor)
                .distinct()
                .toList();
    }
}
