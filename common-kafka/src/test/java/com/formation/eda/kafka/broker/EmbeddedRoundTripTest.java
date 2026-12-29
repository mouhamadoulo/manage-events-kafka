package com.formation.eda.kafka.broker;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.kafka.json.EventJsonSchemaSerializer;
import com.formation.eda.kafka.json.EventTypeRoutingDeserializer;
import com.formation.eda.kafka.json.SchemaCatalog;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Aller-retour producteur / consumer sur un broker <b>embarque</b>, sans Docker (P10-T2).
 *
 * <p><b>Ce que ce test ajoute, et que rien ne couvrait.</b> Les serdes du contrat etaient eprouves
 * <b>en memoire</b> : serialiser puis deserialiser dans le meme processus, sans qu'un octet ne
 * traverse quoi que ce soit ({@code EventJsonSchemaSerdeTest},
 * {@code EventTypeRoutingDeserializerTest}). Or trois choses n'existent qu'au passage d'un broker :
 * le choix de la <b>partition</b> a partir de la cle, la survie des <b>en-tetes</b>, et le fait
 * qu'un consumer neuf relise bien ce qu'un autre groupe a deja lu. Tout cela etait jusqu'ici
 * verifie soit a la main sur le broker du poste, soit par des tests de service qui montent un
 * contexte Spring complet.
 *
 * <p><b>Pourquoi {@code @EmbeddedKafka} SANS {@code @SpringBootTest}.</b> L'annotation est traitee
 * par {@code EmbeddedKafkaCondition}, qui est une {@code ExecutionCondition} <b>et</b> un
 * {@code ParameterResolver} JUnit 5 : sur une classe de test ordinaire, elle demarre le broker et
 * l'injecte en parametre, sans aucun contexte d'application. C'est ce qui fait la difference de
 * cout — les quatre autres tests a broker embarque du depot montent chacun un contexte Spring, et
 * chaque jeu de proprietes distinct en cree un de plus, donc un broker de plus.
 *
 * <p><b>Le registre est simule</b> ({@code mock://}) : le Schema Registry ne s'embarque pas, et ce
 * n'est pas ce qu'on teste ici. Les serialiseurs sont en revanche <b>ceux de production</b>, format
 * de transport Confluent compris — {@code [0x00][id sur 4 octets][JSON]}.
 */
@EmbeddedKafka(partitions = 3, topics = {Topics.ORDER_EVENTS, Topics.PAYMENT_EVENTS})
@DisplayName("aller-retour sur un broker embarque")
class EmbeddedRoundTripTest {

    private static final String SCOPE = "p10t2-roundtrip";
    private static final String REGISTRY_URL = "mock://" + SCOPE;
    private static final int PARTITIONS = 3;

    private static final SchemaCatalog CATALOG = new SchemaCatalog();

    private final List<KafkaConsumer<String, DomainEvent>> consumers = new ArrayList<>();

    @BeforeAll
    static void registerContracts() throws Exception {
        SchemaRegistryClient registry = MockSchemaRegistry.getClientForScope(SCOPE);
        for (String type : List.of("OrderPlaced", "PaymentAuthorized", "PaymentDeclined")) {
            registry.register(CATALOG.subjectFor(type), CATALOG.schemaFor(type));
        }
    }

    @AfterAll
    static void dropRegistry() {
        MockSchemaRegistry.dropScope(SCOPE);
    }

    @AfterEach
    void closeConsumers() {
        this.consumers.forEach(KafkaConsumer::close);
        this.consumers.clear();
    }

    @Test
    @DisplayName("l'evenement publie ressort IDENTIQUE de l'autre cote")
    void theEventComesBackIdentical(EmbeddedKafkaBroker broker) {
        OrderPlaced sent = order("order-rt-1");

        publish(broker, Topics.ORDER_EVENTS, sent);

        ConsumerRecord<String, DomainEvent> received =
                readOne(broker, Topics.ORDER_EVENTS, "groupe-aller-retour", "order-rt-1");

        // L'egalite d'un record Java compare tous ses composants, enveloppe comprise : c'est donc
        // l'eventId, l'instant, la correlation et les lignes qui sont compares, pas une forme.
        assertThat(received.value()).isEqualTo(sent);
        assertThat(received.key()).isEqualTo(sent.partitionKey());
    }

    @Test
    @DisplayName("les en-tetes de contrat survivent au passage du broker")
    void theContractHeadersSurviveTheBroker() {
        // Ils ne sont pas deduits du payload : ce sont des octets a cote, que le producteur pose
        // et que la deduplication, l'aiguillage par type et la trace lisent ensuite. Un en-tete
        // perdu ne provoque aucune erreur — la deduplication cesse, simplement.
        OrderPlaced sent = order("order-rt-2");
        EmbeddedKafkaBroker broker = brokerOf();

        publish(broker, Topics.ORDER_EVENTS, sent);

        ConsumerRecord<String, DomainEvent> received =
                readOne(broker, Topics.ORDER_EVENTS, "groupe-headers", "order-rt-2");

        assertThat(header(received, EventHeaders.EVENT_ID))
                .isEqualTo(sent.envelope().eventId().toString());
        assertThat(header(received, EventHeaders.EVENT_TYPE)).isEqualTo(OrderPlaced.TYPE);
        assertThat(header(received, EventHeaders.CORRELATION_ID))
                .isEqualTo(sent.envelope().correlationId());
    }

    @Test
    @DisplayName("la CLE decide de la partition, et c'est son hachage qui la decide")
    void theKeyDecidesThePartition(EmbeddedKafkaBroker broker) {
        // La regle d'or du depot : la cle de partition determine l'ordre, donc tout evenement du
        // meme agregat porte la meme cle. Jusqu'ici elle n'etait verifiee qu'a la main sur le
        // broker du poste (topic lab.partitioning.v1, phase 3).
        List<Integer> partitions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            partitions.add(publish(broker, Topics.ORDER_EVENTS, order("order-meme-cle")));
        }

        // Non seulement toutes les cinq tombent au meme endroit, mais cet endroit est CALCULABLE :
        // murmur2 de la cle, modulo le nombre de partitions. L'assertion ne constate donc pas une
        // coincidence, elle verifie la fonction.
        int expected = Utils.toPositive(Utils.murmur2(
                "order-meme-cle".getBytes(StandardCharsets.UTF_8))) % PARTITIONS;
        assertThat(partitions).containsOnly(expected);
    }

    @Test
    @DisplayName("deux cles differentes se repartissent sur des partitions differentes")
    void twoKeysLandOnDifferentPartitions(EmbeddedKafkaBroker broker) {
        // Le pendant du test precedent : si tout tombait sur une seule partition, l'ordre serait
        // garanti partout et le parallelisme nul — et les deux tests passeraient l'un sans l'autre.
        int first = publish(broker, Topics.ORDER_EVENTS, order("order-cle-a"));
        int second = publish(broker, Topics.ORDER_EVENTS, order("order-cle-rb"));

        assertThat(first).isNotEqualTo(second);
    }

    @Test
    @DisplayName("deux types sur le MEME topic sont chacun relus dans leur classe")
    void twoTypesOnTheSameTopicAreEachReadBack(EmbeddedKafkaBroker broker) {
        // Le piege paye deux fois dans ce depot : json.value.type ne designe qu'UNE classe, et
        // shop.payment.events.v1 en porte deux. Un PaymentDeclined arrive au constructeur de
        // PaymentAuthorized leve, et l'evenement part en DLT en se faisant passer pour une panne.
        OrderPlaced cause = order("order-rt-3");
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(cause.envelope(),
                "order-rt-3", "cust-p10t2", new BigDecimal("120.00"), "EUR", "auth-1");
        PaymentDeclined declined = PaymentDeclined.causedBy(cause.envelope(),
                "order-rt-4", "cust-p10t2", new BigDecimal("999.00"), "EUR",
                PaymentDeclined.LIMIT_EXCEEDED);

        publish(broker, Topics.PAYMENT_EVENTS, authorized);
        publish(broker, Topics.PAYMENT_EVENTS, declined);

        List<DomainEvent> received = read(broker, Topics.PAYMENT_EVENTS, "groupe-deux-types", "order-rt-", 2);

        assertThat(received).hasSize(2)
                .hasAtLeastOneElementOfType(PaymentAuthorized.class)
                .hasAtLeastOneElementOfType(PaymentDeclined.class)
                .containsExactlyInAnyOrder(authorized, declined);
    }

    @Test
    @DisplayName("un record SANS en-tete de type est quand meme relu, par repli sur l'enveloppe")
    void arecordWithoutTypeHeaderStillReadsBack(EmbeddedKafkaBroker broker) {
        // Le cas n'est pas theorique : un record ecrit a la main, un rejeu depuis un outil, un
        // producteur d'une autre equipe. Le deserialiseur lit alors envelope.eventType DANS le
        // payload. Ce test est le seul qui le verifie a travers un broker — en memoire, l'absence
        // d'en-tete se simule, ici elle est reelle.
        OrderPlaced sent = order("order-rt-5");

        publishWithoutHeaders(broker, Topics.ORDER_EVENTS, sent);

        ConsumerRecord<String, DomainEvent> received =
                readOne(broker, Topics.ORDER_EVENTS, "groupe-repli", "order-rt-5");

        assertThat(received.headers().lastHeader(EventHeaders.EVENT_TYPE)).isNull();
        assertThat(received.value()).isEqualTo(sent);
    }

    @Test
    @DisplayName("un SECOND groupe relit tout : les offsets sont par groupe, pas par topic")
    void asecondGroupReadsEverythingAgain(EmbeddedKafkaBroker broker) {
        OrderPlaced sent = order("order-rt-6");
        publish(broker, Topics.ORDER_EVENTS, sent);

        // Le premier groupe lit et commite. Le second, cree ensuite, part de earliest et retrouve
        // le meme evenement : c'est ce qui permet aux cinq services de la saga de lire les memes
        // topics sans se marcher dessus — et c'est aussi pourquoi la table processed_event a une
        // cle COMPOSITE (event_id, consumer_group).
        assertThat(readKeys(broker, Topics.ORDER_EVENTS, "groupe-un", "order-rt-6")).contains("order-rt-6");
        assertThat(readKeys(broker, Topics.ORDER_EVENTS, "groupe-deux", "order-rt-6")).contains("order-rt-6");
    }

    // ---------------------------------------------------------------- outils

    private static EmbeddedKafkaBroker brokerOf() {
        return org.springframework.kafka.test.condition.EmbeddedKafkaCondition.getBroker();
    }

    /** @return la partition choisie par le producteur, qui est ce qu'on veut souvent verifier. */
    private int publish(EmbeddedKafkaBroker broker, String topic, DomainEvent event) {
        try (KafkaProducer<String, DomainEvent> producer = producer(broker)) {
            ProducerRecord<String, DomainEvent> record =
                    new ProducerRecord<>(topic, event.partitionKey(), event);
            record.headers().add(EventHeaders.EVENT_ID,
                    bytes(event.envelope().eventId().toString()));
            record.headers().add(EventHeaders.EVENT_TYPE, bytes(event.envelope().eventType()));
            record.headers().add(EventHeaders.CORRELATION_ID,
                    bytes(event.envelope().correlationId()));

            // WHY le get() : un send() dont on ignore le CompletableFuture perd en silence —
            // ni exception, ni log, ni metrique (CLAUDE.md §5). Et sans attendre, le consumer
            // qui suit lirait un log vide.
            RecordMetadata metadata = producer.send(record).get();
            return metadata.partition();
        }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private void publishWithoutHeaders(EmbeddedKafkaBroker broker, String topic, DomainEvent event) {
        try (KafkaProducer<String, DomainEvent> producer = producer(broker)) {
            producer.send(new ProducerRecord<>(topic, event.partitionKey(), event)).get();
        }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private KafkaProducer<String, DomainEvent> producer(EmbeddedKafkaBroker broker) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EventJsonSchemaSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put("schema.registry.url", REGISTRY_URL);
        return new KafkaProducer<>(config);
    }

    /**
     * Lit le record de cette cle, et lui seul.
     *
     * <p><b>WHY filtrer par cle plutot que « lire LE record ».</b> {@code @EmbeddedKafka} pose sur
     * la classe demarre <b>un seul</b> broker pour toute la classe, et rien n'efface les topics
     * entre deux tests : une methode qui lit « le » record d'un topic lit en fait ceux de ses
     * predecesseurs — paye ici meme, deux assertions tombees sur « Expected size: 1 but was: 4 ».
     * C'est le prix du broker partage, et c'est exactement ce qui le rend rapide.
     */
    private ConsumerRecord<String, DomainEvent> readOne(EmbeddedKafkaBroker broker, String topic,
            String group, String key) {
        List<ConsumerRecord<String, DomainEvent>> records = poll(broker, topic, group, key, 1);
        assertThat(records).as("un record de cle %s attendu sur %s", key, topic).hasSize(1);
        return records.getFirst();
    }

    private List<DomainEvent> read(EmbeddedKafkaBroker broker, String topic, String group,
            String keyPrefix, int expected) {
        return poll(broker, topic, group, keyPrefix, expected).stream()
                .map(ConsumerRecord::value).toList();
    }

    private List<String> readKeys(EmbeddedKafkaBroker broker, String topic, String group,
            String key) {
        return poll(broker, topic, group, key, 1).stream().map(ConsumerRecord::key).toList();
    }

    /**
     * Sonde jusqu'a obtenir {@code expected} records, ou jusqu'a epuisement du temps.
     *
     * <p><b>WHY une boucle et non un seul {@code poll()}.</b> Un unique appel rend <b>un lot</b>,
     * pas le topic : correct tant qu'il n'y a qu'un ou deux records, puis il tronque en silence.
     * Le depot a paye deux conclusions fausses d'affilee sur cette forme naive en phase 7
     * (CLAUDE.md §5). Et il n'y a pas de borne d'offset fiable a attendre : on sonde, borne par le
     * temps.
     */
    private List<ConsumerRecord<String, DomainEvent>> poll(EmbeddedKafkaBroker broker, String topic,
            String group, String keyPrefix, int expected) {
        KafkaConsumer<String, DomainEvent> consumer = consumer(broker, group);
        this.consumers.add(consumer);
        consumer.subscribe(List.of(topic));

        List<ConsumerRecord<String, DomainEvent>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (collected.size() < expected && System.nanoTime() < deadline) {
            ConsumerRecords<String, DomainEvent> batch = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, DomainEvent> record : batch.records(topic)) {
                if (record.key() != null && record.key().startsWith(keyPrefix)) {
                    collected.add(record);
                }
            }
        }
        consumer.commitSync();
        return collected;
    }

    private KafkaConsumer<String, DomainEvent> consumer(EmbeddedKafkaBroker broker, String group) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                EventTypeRoutingDeserializer.class);
        config.put("schema.registry.url", REGISTRY_URL);
        return new KafkaConsumer<>(config);
    }

    private static String header(ConsumerRecord<String, DomainEvent> record, String name) {
        var header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static OrderPlaced order(String orderId) {
        return OrderPlaced.of(orderId, "cust-p10t2",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("10.00"))), "EUR",
                OrderChannel.WEB);
    }
}
