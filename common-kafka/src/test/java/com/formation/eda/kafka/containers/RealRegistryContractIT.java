package com.formation.eda.kafka.containers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.json.EventJsonSchemaSerializer;
import com.formation.eda.kafka.json.EventTypeRoutingDeserializer;
import com.formation.eda.kafka.json.SchemaCatalog;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.schemaregistry.json.JsonSchema;
import io.confluent.kafka.schemaregistry.json.JsonSchemaProvider;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le contrat contre un <b>vrai</b> Schema Registry et un <b>vrai</b> broker (P10-T3).
 *
 * <p><b>Ce que cet IT etablit, et qu'aucun test du depot ne pouvait etablir.</b> Tous les tests de
 * serde, y compris ceux a broker embarque de P10-T2, parlent a un registre <b>simule</b>
 * ({@code mock://}) : une autre implementation, en memoire, qui ne parle pas HTTP et n'applique
 * pas la compatibilite comme le service qui tournera en production. Trois faits ne s'observent donc
 * qu'ici :
 *
 * <ol>
 *   <li>les schemas <b>ecrits a la main</b> du depot sont acceptes par le registre reel, sous les
 *       sujets que {@code subjects.properties} declare ;</li>
 *   <li>l'identifiant inscrit dans chaque message — les quatre octets apres le {@code 0x00} — est
 *       bien <b>celui que le registre a attribue</b>, et non un numero local ;</li>
 *   <li>la compatibilite <b>BACKWARD</b> est appliquee par le registre, qui refuse en HTTP un
 *       schema cassant. C'est la garantie sur laquelle repose toute l'evolution des contrats, et
 *       elle n'avait jamais ete exercee.</li>
 * </ol>
 *
 * <p>Images : {@code apache/kafka:4.4.0}, {@code confluentinc/cp-schema-registry:8.4.1},
 * {@code postgres:18-alpine} — les memes que {@code infra/docker-compose.yml}.
 */
@DisplayName("le contrat contre un vrai registre et un vrai broker")
class RealRegistryContractIT {

    private static final String TOPIC = Topics.ORDER_EVENTS;
    private static final SchemaCatalog CATALOG = new SchemaCatalog();

    private static SchemaRegistryClient registry;
    private static int orderPlacedSchemaId;

    @BeforeAll
    static void registerContractsAndTopic() throws Exception {
        // WHY la liste de providers : les constructeurs courts de CachedSchemaRegistryClient
        // n'enregistrent QUE le provider Avro. Le registre rend alors bien un id a
        // l'enregistrement — donc tout semble marcher — et echoue seulement a la RELECTURE du
        // schema, sur « Invalid schema type JSON ». Le depot n'ayant pas une ligne d'Avro, le
        // defaut n'apparait qu'au premier test qui relit un schema par son id.
        registry = new CachedSchemaRegistryClient(IntegrationStack.registryUrl(), 50,
                List.of(new JsonSchemaProvider()), null);

        // Exactement ce que fait infra/schemas/register-schemas.ps1 : le schema est ECRIT, pas
        // derive de la classe. auto.register.schemas=false cote producteur rend cet
        // enregistrement obligatoire — un deploiement ne doit pas pouvoir creer un contrat par
        // effet de bord.
        orderPlacedSchemaId = registry.register(CATALOG.subjectFor(OrderPlaced.TYPE),
                CATALOG.schemaFor(OrderPlaced.TYPE));

        try (Admin admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, IntegrationStack.bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 1))).all().get();
        }
    }

    @Test
    @DisplayName("le registre reel accepte le schema du depot, et lui attribue un id")
    void therealRegistryAcceptsTheRepositorySchema() throws Exception {
        assertThat(orderPlacedSchemaId).isPositive();

        // Le sujet porte le nom du TOPIC et celui du TYPE (TopicRecordNameStrategy) : c'est ce qui
        // permet a un topic de transporter plusieurs types d'evenements.
        assertThat(registry.getAllSubjects()).contains(TOPIC + "-" + OrderPlaced.TYPE);

        JsonSchema stored = (JsonSchema) registry.getSchemaById(orderPlacedSchemaId);
        // Le titre vient du FICHIER. Derive de la classe, il vaudrait « Order Placed », avec une
        // espace, donc un autre sujet (CLAUDE.md §5).
        assertThat(stored.canonicalString()).contains("\"title\":\"OrderPlaced\"");
    }

    @Test
    @DisplayName("l'id inscrit dans le message est celui que le REGISTRE a attribue")
    void theIdInTheMessageIsTheRegistryOne() {
        OrderPlaced event = order("order-it-1");
        publish(event);

        byte[] raw = readRawBytes("order-it-1");

        // Format de transport Confluent : [0x00][id sur 4 octets][JSON].
        assertThat(raw[0]).as("octet magique").isZero();
        int idInMessage = ByteBuffer.wrap(raw, 1, 4).getInt();
        assertThat(idInMessage)
                .as("l'id du message doit etre celui du registre, pas un numero local")
                .isEqualTo(orderPlacedSchemaId);

        String payload = new String(raw, 5, raw.length - 5, StandardCharsets.UTF_8);
        // Et le payload reste du JSON lisible : les dates en ISO-8601, le montant a son echelle.
        assertThat(payload).contains("\"orderId\":\"order-it-1\"")
                .contains("\"totalAmount\":10.00")
                .contains("\"occurredAt\":\"20");
    }

    @Test
    @DisplayName("aller-retour complet : serialiseur et deserialiseur de production")
    void afullRoundTripThroughTheRealStack() {
        OrderPlaced sent = order("order-it-2");

        publish(sent);

        ConsumerRecord<String, DomainEvent> received = readOne("order-it-2");
        assertThat(received.value()).isEqualTo(sent);
        assertThat(received.key()).isEqualTo(sent.partitionKey());
    }

    @Test
    @DisplayName("le registre REFUSE un schema cassant : la compatibilite BACKWARD est reelle")
    void therealRegistryRefusesABreakingSchema() throws Exception {
        String subject = TOPIC + "-OrderPlacedCompat";
        JsonSchema v1 = CATALOG.schemaFor(OrderPlaced.TYPE);
        registry.register(subject, v1);
        // Pose explicitement, et non laissee a une variable d'environnement de l'image : une
        // compatibilite mal nommee passerait pour NONE, et ce test deviendrait vert en
        // n'exercant plus rien.
        registry.updateCompatibility(subject, "BACKWARD");
        assertThat(registry.getCompatibility(subject)).isEqualTo("BACKWARD");

        // WHY un changement de TYPE : un champ du contrat qui passe de string a number est une
        // rupture sans ambiguite — aucun consumer porteur du nouveau schema ne relit les messages
        // deja ecrits. (Un champ obligatoire AJOUTE est refuse lui aussi : voir
        // SchemaEvolutionIT#anAddedRequiredFieldIsRefused, qui nomme la regle du registre. Une
        // mesure contraire avait ete consignee ici ; elle portait sur une mutation qui n'avait pas
        // trouve sa cible, donc sur le schema intact.)
        String v1Text = v1.canonicalString();
        String breakingText = currencyBecomesANumber(v1Text);
        // WHY cette assertion AVANT d'enregistrer : une mutation qui ne trouve pas sa cible rend la
        // chaine telle quelle, donc le « schema cassant » serait le schema v1. Le registre
        // l'accepterait comme un doublon, aucune exception ne serait levee, et le test echouerait
        // en designant la compatibilite — qui n'y serait pour rien. Paye a l'ecriture.
        assertThat(breakingText).as("le schema cassant doit vraiment differer").isNotEqualTo(v1Text);

        JsonSchema breaking = new JsonSchema(breakingText);
        assertThat(registry.testCompatibility(subject, breaking))
                .as("le registre doit juger ce schema incompatible").isFalse();

        assertThatThrownBy(() -> registry.register(subject, breaking))
                .isInstanceOf(RestClientException.class);

        // Et le sujet reste a sa version 1 : un refus ne laisse rien derriere lui.
        assertThat(registry.getAllVersions(subject)).containsExactly(1);
    }

    @Test
    @DisplayName("un type NON enregistre echoue a la publication, pas a la lecture")
    void anunregisteredTypeFailsOnPublish() {
        // Le piege paye en P9-T5 : ajouter un type sans sa ligne de sujet laisse tous les tests
        // verts et echoue a la PREMIERE publication. Ici on le constate contre le vrai registre,
        // sur un topic ou le sujet n'existe pas — le producteur demande la derniere version du
        // sujet (use.latest.version=true) et ne la trouve pas.
        assertThatThrownBy(() -> publishTo("shop.order.events.v1.retry-1", order("order-it-3")))
                .isInstanceOf(IllegalStateException.class)
                .rootCause()
                .hasMessageContaining("Subject");
    }

    // ---------------------------------------------------------------- outils

    private void publish(OrderPlaced event) {
        publishTo(TOPIC, event);
    }

    private void publishTo(String topic, OrderPlaced event) {
        try (KafkaProducer<String, DomainEvent> producer = producer()) {
            ProducerRecord<String, DomainEvent> record =
                    new ProducerRecord<>(topic, event.partitionKey(), event);
            record.headers().add(EventHeaders.EVENT_TYPE,
                    event.envelope().eventType().getBytes(StandardCharsets.UTF_8));
            producer.send(record).get();
        }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private KafkaProducer<String, DomainEvent> producer() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, IntegrationStack.bootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EventJsonSchemaSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put("schema.registry.url", IntegrationStack.registryUrl());
        return new KafkaProducer<>(config);
    }

    private ConsumerRecord<String, DomainEvent> readOne(String key) {
        Properties config = consumerConfig("groupe-" + key);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                EventTypeRoutingDeserializer.class);
        try (KafkaConsumer<String, DomainEvent> consumer = new KafkaConsumer<>(config)) {
            List<ConsumerRecord<String, DomainEvent>> records = poll(consumer, key);
            assertThat(records).as("un record de cle %s", key).hasSize(1);
            return records.getFirst();
        }
    }

    private byte[] readRawBytes(String key) {
        Properties config = consumerConfig("groupe-brut-" + key);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
            List<ConsumerRecord<String, byte[]>> records = poll(consumer, key);
            assertThat(records).as("un record brut de cle %s", key).hasSize(1);
            return records.getFirst().value();
        }
    }

    /**
     * Sonde jusqu'a trouver le record de cette cle, borne par le temps.
     *
     * <p>Les conteneurs sont partages par toutes les classes de ce socle, et les topics ne sont pas
     * effaces entre deux tests : chaque test porte donc sa propre cle et ne lit qu'elle — meme
     * arbitrage qu'en P10-T2, ou lire « LE record » lisait ceux des tests precedents.
     */
    private <V> List<ConsumerRecord<String, V>> poll(KafkaConsumer<String, V> consumer, String key) {
        consumer.subscribe(List.of(TOPIC));
        List<ConsumerRecord<String, V>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (collected.isEmpty() && System.nanoTime() < deadline) {
            ConsumerRecords<String, V> batch = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, V> record : batch.records(TOPIC)) {
                if (key.equals(record.key())) {
                    collected.add(record);
                }
            }
        }
        return collected;
    }

    private static Properties consumerConfig(String group) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, IntegrationStack.bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put("schema.registry.url", IntegrationStack.registryUrl());
        return config;
    }

    /** Fait passer {@code currency} de {@code string} a {@code number}, sur l'arbre JSON. */
    private static String currencyBecomesANumber(String schemaText) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode schema = (ObjectNode) mapper.readTree(schemaText);
            ObjectNode currency = (ObjectNode) schema.get("properties").get("currency");
            currency.put("type", "number");
            return mapper.writeValueAsString(schema);
        }
        catch (Exception malformed) {
            throw new IllegalStateException(malformed);
        }
    }

    private static OrderPlaced order(String orderId) {
        return OrderPlaced.of(orderId, "cust-p10t3",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("10.00"))), "EUR",
                OrderChannel.WEB);
    }
}
