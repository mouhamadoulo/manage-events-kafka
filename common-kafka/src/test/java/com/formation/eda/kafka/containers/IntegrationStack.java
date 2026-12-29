package com.formation.eda.kafka.containers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Les trois conteneurs de l'infra, demarres une fois pour toute la JVM de test (P10-T3).
 *
 * <p><b>Ce que ce socle apporte, et que ni le broker embarque ni {@code mock://} ne peuvent
 * donner.</b> Jusqu'ici, aucun test du depot n'avait jamais parle a un <b>vrai</b> Schema
 * Registry : les serdes de production etaient configures sur un registre simule, qui est une
 * autre implementation. Un registre simule ne parle pas HTTP, n'applique pas la compatibilite de
 * la meme facon, et ne connait pas les codes d'erreur que le service recevra en production. De
 * meme, le broker embarque n'est pas l'image {@code apache/kafka:4.4.0} : ni la meme version, ni
 * la meme configuration par defaut.
 *
 * <p><b>Pourquoi des conteneurs statiques et non {@code @Testcontainers}.</b> L'extension JUnit
 * arrete les conteneurs a la fin de chaque classe ; trois demarrages par classe de test
 * couteraient plus que tout le reste du build. Demarres ici, ils sont partages par toutes les
 * classes qui touchent ce socle et liberes a l'arret de la JVM — c'est le
 * <i>singleton container pattern</i>, et c'est le meme arbitrage que le broker embarque partage
 * de P10-T2 : ce qui le rend rapide est aussi ce qui oblige chaque test a s'isoler lui-meme
 * (cles distinctes, sujets distincts).
 *
 * <p><b>Trois pieges de cette stack, tous deja payes</b> (CLAUDE.md §5) :
 * <ul>
 *   <li>il n'existe <b>aucun</b> module Testcontainers pour le Schema Registry : il se monte en
 *       {@link GenericContainer}, donc c'est a nous d'ecrire son attente de disponibilite ;</li>
 *   <li>{@code SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS} attend un prefixe de <b>protocole de
 *       securite</b> ({@code PLAINTEXT://}), pas un nom de listener — {@code INTERNAL://} echoue
 *       sur « No supported Kafka endpoints are configured » ;</li>
 *   <li>le volume de Postgres 18 se monte sur {@code /var/lib/postgresql} et <b>non</b> sur
 *       {@code .../data} ; ici il n'y a pas de volume, mais l'image est la meme que celle du
 *       compose, donc la version l'est aussi.</li>
 * </ul>
 */
public final class IntegrationStack {

    /** Le nom sous lequel le registre joindra le broker, DANS le reseau Docker. */
    private static final String KAFKA_ALIAS = "kafka";

    /** Port du listener interne : celui du compose, pour que la configuration se relise pareil. */
    private static final int KAFKA_INTERNAL_PORT = 19092;

    private static final Network NETWORK = Network.newNetwork();

    @SuppressWarnings("resource")
    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0")
            .withNetwork(NETWORK)
            .withNetworkAliases(KAFKA_ALIAS)
            // WHY un listener supplementaire : getBootstrapServers() rend une adresse de l'HOTE
            // (localhost:port publie), inutilisable depuis un autre conteneur. Le registre, lui,
            // vit dans le reseau Docker et doit joindre « kafka:19092 » — exactement le double
            // listener du docker-compose du depot.
            .withListener(KAFKA_ALIAS + ":" + KAFKA_INTERNAL_PORT);

    @SuppressWarnings("resource")
    private static final GenericContainer<?> REGISTRY =
            new GenericContainer<>("confluentinc/cp-schema-registry:8.4.1")
                    .withNetwork(NETWORK)
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    // Prefixe de PROTOCOLE, pas de listener (voir le javadoc de la classe).
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
                            "PLAINTEXT://" + KAFKA_ALIAS + ":" + KAFKA_INTERNAL_PORT)
                    .withEnv("SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL", "backward")
                    // L'image ne contient pas curl (CLAUDE.md §5), donc l'attente passe par le
                    // journal et par le port, jamais par une commande dans le conteneur.
                    .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200))
                    .withStartupTimeout(Duration.ofMinutes(3));

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("eda")
                    .withUsername("eda")
                    .withPassword("eda");

    static {
        // Ordre impose : le registre stocke ses schemas DANS Kafka (_schemas), donc il ne demarre
        // pas sans broker. Postgres est independant et part en meme temps.
        POSTGRES.start();
        KAFKA.start();
        REGISTRY.start();
    }

    private IntegrationStack() {
    }

    /** Adresse du broker vue depuis l'HOTE, donc depuis les tests. */
    public static String bootstrapServers() {
        return KAFKA.getBootstrapServers();
    }

    /** Adresse HTTP du registre vue depuis l'hote. */
    public static String registryUrl() {
        return "http://" + REGISTRY.getHost() + ":" + REGISTRY.getMappedPort(8081);
    }

    public static String jdbcUrl() {
        return POSTGRES.getJdbcUrl();
    }

    /**
     * L'URL d'une AUTRE base du meme conteneur.
     *
     * <p>Le depot tient une base par service — c'est ce qui rend toute jointure entre services
     * impossible, donc ce qui force le couplage a passer par les evenements. Un test de bout en
     * bout doit reproduire cette separation, sans quoi il prouverait une architecture qui n'est
     * pas celle qui tourne.
     */
    public static String jdbcUrlFor(String database) {
        return "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432)
                + "/" + database;
    }

    /** Cree la base si elle n'existe pas (equivalent d'{@code infra/postgres/init-databases.sh}). */
    public static void createDatabase(String database) {
        try (Connection connection = DriverManager.getConnection(jdbcUrl(), username(), password());
                Statement statement = connection.createStatement()) {
            try (ResultSet existing = statement.executeQuery(
                    "select 1 from pg_database where datname = '" + database + "'")) {
                if (existing.next()) {
                    return;
                }
            }
            // WHY pas de parametre lie : « create database » n'en accepte pas, et le nom vient
            // d'une constante du test, jamais d'une entree.
            statement.executeUpdate("create database " + database);
        }
        catch (SQLException failure) {
            throw new IllegalStateException("creation de la base " + database, failure);
        }
    }

    public static String username() {
        return POSTGRES.getUsername();
    }

    public static String password() {
        return POSTGRES.getPassword();
    }
}
