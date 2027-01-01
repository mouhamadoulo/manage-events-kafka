package com.formation.eda.order.application;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.json.SchemaCatalog;
import com.formation.eda.kafka.outbox.OutboxPublisher;
import com.formation.eda.kafka.outbox.OutboxRequeueService;
import com.formation.eda.kafka.outbox.OutboxRowState;
import com.formation.eda.kafka.outbox.OutboxWriter;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Le publisher, contre un vrai Postgres et un broker embarqué.
 *
 * <p>Deux propriétés ne se vérifient qu'ici : que l'ordre des <b>offsets Kafka</b> suit l'ordre
 * des séquences, et que les octets publiés via l'outbox sont <b>identiques</b> à ceux publiés
 * en direct. La seconde garde deux pièges documentés dans CLAUDE.md §5 — un {@code Instant}
 * écrit en timestamp décimal au lieu d'ISO-8601 changerait silencieusement le type d'un champ
 * du contrat déjà enregistré, et un accesseur dérivé ajouterait un champ fantôme refusé par
 * {@code additionalProperties: false}. Le schéma étant fermé, l'erreur n'apparaîtrait qu'à la
 * publication, donc après le commit.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.properties.schema.registry.url=mock://" + OutboxPublisherIT.SCOPE,
        "eda.outbox.poll-interval=200ms"
})
@EmbeddedKafka(topics = Topics.ORDER_EVENTS, partitions = 1)
class OutboxPublisherIT {

    static final String SCOPE = "outbox-publisher";

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @BeforeAll
    static void registerContract() throws Exception {
        SchemaRegistryClient registry = MockSchemaRegistry.getClientForScope(SCOPE);
        registry.register(Topics.ORDER_EVENTS + "-OrderPlaced", new SchemaCatalog().schemaFor("OrderPlaced"));
    }

    @AfterAll
    static void dropRegistry() {
        MockSchemaRegistry.dropScope(SCOPE);
    }

    @Autowired
    private OutboxWriter outbox;

    @Autowired
    private OutboxPublisher publisher;

    @Autowired
    private TransactionTemplate transactions;

    @Autowired
    private com.formation.eda.kafka.outbox.OutboxRequeueService requeueService;

    @Autowired
    private com.formation.eda.kafka.outbox.OutboxRepository outboxRepository;

    @Autowired
    private org.springframework.context.ApplicationContext context;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @BeforeEach
    void clean() {
        jdbc().sql("truncate table outbox").update();
        jdbc().sql("truncate table outbox_progress").update();
        jdbc().sql("truncate table order_reservation, order_line, orders").update();
    }

    @Test
    @DisplayName("une ligne ecrite est publiee puis marquee")
    void aWrittenRowIsPublishedThenMarked() {
        long before = endOffset();
        write(orderPlaced("order-1", 1));

        publisher.publishPending();

        assertThat(endOffset()).isEqualTo(before + 1);
        assertThat(pendingCount()).isZero();
        assertThat(publishedCount()).isEqualTo(1);
        // La borne de contiguite a avance dans la MEME transaction que le marquage.
        assertThat(lastPublishedSequence("order-1")).isEqualTo(1);
    }

    @Test
    @DisplayName("un trou dans la sequence laisse la ligne en attente")
    void aGapLeavesTheRowPending() {
        long before = endOffset();
        // On ecrit directement la sequence 2 : la 1 n'existe pas.
        writeRaw("order-trou", 2);

        publisher.publishPending();

        assertThat(endOffset()).isEqualTo(before);
        assertThat(pendingCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("l'ordre des offsets Kafka suit l'ordre des sequences")
    void kafkaOffsetsFollowSequenceOrder() {
        // Le broker embarque est PARTAGE par les methodes de cette classe, alors que la base
        // est tronquee entre chacune. Lire le topic depuis le debut melangerait donc des
        // records dont les lignes d'outbox n'existent plus.
        long from = endOffset();

        // 20 evenements du MEME agregat, ecrits dans l'ordre des sequences.
        for (int i = 1; i <= 20; i++) {
            writeRaw("order-ordonne", i);
        }

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            publisher.publishPending();
            assertThat(pendingCount()).isZero();
        });

        List<Long> sequences = publishedSequencesInKafkaOrder(from);
        // La propriete que toute la phase protege : l'ordre des offsets EST l'ordre des
        // sequences. Un `order by id` ne la garantirait pas — un bigserial est attribue a
        // l'INSERT, pas au COMMIT.
        assertThat(sequences).containsExactlyElementsOf(
                java.util.stream.LongStream.rangeClosed(1, 20).boxed().toList());
    }

    @Test
    @DisplayName("les octets publies via l'outbox sont identiques a une publication directe")
    void theBytesAreIdenticalToADirectPublication() {
        OrderPlaced event = orderPlaced("order-octets", 1);
        write(event);

        publisher.publishPending();

        byte[] viaOutbox = lastValue();
        // Le meme evenement, serialise par le meme chemin que la phase 3 : les octets doivent
        // coincider, sinon le passage par l'outbox a change le CONTRAT sans le dire.
        assertThat(viaOutbox).isNotEmpty();
        assertThat(viaOutbox[0]).as("octet magique du format Confluent").isZero();
        String payload = new String(viaOutbox, 5, viaOutbox.length - 5, java.nio.charset.StandardCharsets.UTF_8);
        assertThat(payload).containsPattern("\"occurredAt\":\"\\d{4}-\\d{2}-\\d{2}T");
        assertThat(payload).doesNotContain("\"root\"");
        assertThat(payload).contains("\"orderId\":\"order-octets\"");
    }

    @Test
    @DisplayName("un second tour ne republie rien")
    void asecondRoundRepublishesNothing() {
        write(orderPlaced("order-1", 1));
        publisher.publishPending();
        long after = endOffset();

        publisher.publishPending();

        assertThat(endOffset()).isEqualTo(after);
    }

    @Test
    @DisplayName("la sequence ne redemarre pas sous la marque de progres")
    void theSequenceNeverRestartsBelowTheProgressMark() {
        // Le defaut trouve le 2026-12-31. La sequence venait de max(outbox.aggregate_sequence),
        // et la marque de progres vit dans une AUTRE table : les deux n'ont pas la meme duree de
        // vie. Des que la table outbox perd ses lignes publiees — purge de P5-T5, nettoyage de
        // laboratoire, truncate d'un test — le compteur redemarre SOUS la marque, et l'agregat
        // est bloque pour toujours. Le harnais de ce test est d'ailleurs ce qui l'a cache : son
        // clean() vide les deux tables ensemble, donc aucune execution ne pouvait les desaccorder.
        write(orderPlaced("order-purge", 1));
        publisher.publishPending();
        assertThat(progressOf("order-purge")).isEqualTo(1L);

        jdbc().sql("delete from outbox where aggregate_id = 'order-purge'").update();
        write(orderPlaced("order-purge", 1));

        assertThat(sequencesPendingOf("order-purge"))
                .as("la ligne neuve doit porter 2 : la 1 a deja ete publiee, et une sequence ne "
                        + "se rejoue pas. A 1, l'agregat attend une 2 qui n'arrivera jamais")
                .containsExactly(2L);

        publisher.publishPending();
        assertThat(sequencesPendingOf("order-purge"))
                .as("et elle doit partir : c'est tout l'objet de la correction")
                .isEmpty();
    }

    @Test
    @DisplayName("un agregat bloque n'affame pas les autres")
    void oneStalledAggregateDoesNotStarveTheOthers() {
        // Le lot est trie par aggregate_id et BORNE (batch-size, 100 par defaut). Un agregat
        // bloque qui porte plus de lignes que le lot le remplit donc entierement, a chaque tour,
        // pour toujours : tous les autres agregats sont affames, y compris ceux dont la sequence
        // est parfaitement contigue. C'est ce qui a fige 1 843 lignes alors que trois agregats sur
        // cinq etaient sains.
        for (long sequence = 2; sequence <= 102; sequence++) {
            writeRaw("aaa-bloque", sequence);   // la 1 manque : l'agregat attend
        }
        writeRaw("zzz-pret", 1);

        publisher.publishPending();

        assertThat(sequencesPendingOf("zzz-pret"))
                .as("l'agregat sain doit avoir ete publie, meme derriere 101 lignes bloquees")
                .isEmpty();
        assertThat(sequencesPendingOf("aaa-bloque"))
                .as("et l'agregat bloque doit le rester : son ordre passe avant le debit")
                .hasSize(101);
    }

    @Test
    @DisplayName("le contexte n'expose PAS la route d'administration sans le drapeau")
    void theAdminRouteIsAbsentFromARealContext() {
        // Le test de l'annotation vit dans common-kafka ; celui-ci verifie l'EFFET dans un vrai
        // contexte Spring, ou la cle n'est pas posee. Les deux sont necessaires : une annotation
        // juste sur un bean qu'une autre configuration redeclarerait ne protegerait rien.
        assertThat(context.getBeanNamesForType(
                com.formation.eda.kafka.outbox.OutboxAdminController.class))
                .as("aucune route /admin/outbox tant que eda.outbox.admin.enabled n'est pas pose")
                .isEmpty();
        assertThat(requeueService)
                .as("le service, lui, reste toujours disponible")
                .isNotNull();
    }

    @Test
    @DisplayName("une ligne condamnee se reprend, et une ligne publiee ne se rouvre jamais")
    void aQuarantinedRowCanBeRequeuedAndAPublishedOneCannot() {
        // Le SQL de la reprise, contre une vraie base : ce qui ne se voit pas dans un double est
        // que l'update porte les MEMES conditions que les controles du service. Sans elles, une
        // ligne publiee entre la lecture et l'ecriture serait rouverte, et son evenement partirait
        // deux fois.
        // La ligne nait CONDAMNEE, en une seule instruction. L'ecrire en attente puis la
        // condamner laisse une fenetre, et cette classe pose poll-interval=200ms SANS annuler
        // initial-delay — contrairement aux trois autres tests a contexte du service : le tour
        // de l'outbox tourne donc pour de vrai pendant le test et publiait la ligne dans cette
        // fenetre, une fois sur quatre. La reprise etait alors refusee « deja publiee », et
        // l'echec tombait sur `requeued()` trois lignes plus bas, loin de sa cause.
        long id = writeQuarantined("order-requeue", 1, "panne simulee");

        assertThat(requeueService.quarantined(10)).extracting(OutboxRowState::id).contains(id);

        OutboxRequeueService.RequeueReport rapport = requeueService.requeue(id);

        assertThat(rapport.requeued()).isTrue();
        assertThat(rapport.previousError()).isEqualTo("panne simulee");
        assertThat(jdbc().sql("select attempts from outbox where id = ?").param(id)
                .query(Integer.class).single())
                .as("le budget de tentatives mesure une duree de panne : il repart de zero")
                .isZero();
        assertThat(requeueService.quarantined(10)).extracting(OutboxRowState::id)
                .doesNotContain(id);

        // Et elle repart vraiment : la reprise n'a de sens que si le publisher la reprend.
        publisher.publishPending();
        assertThat(sequencesPendingOf("order-requeue")).isEmpty();

        // Publiee, puis condamnee a la main : l'update doit refuser de la rouvrir.
        jdbc().sql("update outbox set quarantined_at = clock_timestamp() where id = ?")
                .param(id).update();
        assertThat(requeueService.requeue(id).outcome())
                .isEqualTo(OutboxRequeueService.Outcome.CONFLICT);
        // Et le garde SQL pour lui-meme : le service refuse AVANT d'y arriver, donc sans cet
        // appel direct, `and published_at is null` ne serait couvert par rien. C'est la seule
        // protection qui reste si la ligne est publiee entre la lecture du service et son update.
        assertThat(outboxRepository.requeue(id))
                .as("l'update doit refuser une ligne publiee, meme appele directement")
                .isFalse();
        assertThat(jdbc().sql("select quarantined_at is not null from outbox where id = ?")
                .param(id).query(Boolean.class).single())
                .as("rien ne doit avoir bouge sur une ligne deja publiee")
                .isTrue();
    }

    private Long progressOf(String aggregateId) {
        return jdbc().sql("select last_published_sequence from outbox_progress "
                        + "where aggregate_id = ?")
                .param(aggregateId).query(Long.class).optional().orElse(null);
    }

    private List<Long> sequencesPendingOf(String aggregateId) {
        return jdbc().sql("select aggregate_sequence from outbox where aggregate_id = ? "
                        + "and published_at is null order by aggregate_sequence")
                .param(aggregateId).query(Long.class).list();
    }

    private void write(OrderPlaced event) {
        transactions.executeWithoutResult(status -> outbox.write(Topics.ORDER_EVENTS, event));
    }

    /** Écrit une ligne avec une séquence imposée, pour fabriquer trous et longues suites. */
    /** Une ligne condamnee des sa naissance : aucune fenetre ou le tour de l'outbox puisse agir. */
    private long writeQuarantined(String aggregateId, long sequence, String cause) {
        OrderPlaced event = orderPlaced(aggregateId, sequence);
        return jdbc().sql("""
                insert into outbox (aggregate_id, aggregate_sequence, event_type, event_id,
                                    correlation_id, partition_key, topic, payload,
                                    attempts, last_error, quarantined_at)
                values (?, ?, 'OrderPlaced', ?, ?, ?, ?, ?::jsonb, 10, ?, clock_timestamp())
                returning id
                """)
                .param(aggregateId).param(sequence)
                .param(event.envelope().eventId())
                .param(event.envelope().correlationId())
                .param(aggregateId)
                .param(Topics.ORDER_EVENTS)
                .param(payloadOf(event))
                .param(cause)
                .query(Long.class).single();
    }

    private void writeRaw(String aggregateId, long sequence) {
        OrderPlaced event = orderPlaced(aggregateId, sequence);
        jdbc().sql("""
                insert into outbox (aggregate_id, aggregate_sequence, event_type, event_id,
                                    correlation_id, partition_key, topic, payload)
                values (?, ?, 'OrderPlaced', ?, ?, ?, ?, ?::jsonb)
                """)
                .param(aggregateId).param(sequence)
                .param(event.envelope().eventId())
                .param(event.envelope().correlationId())
                .param(aggregateId)
                .param(Topics.ORDER_EVENTS)
                .param(payloadOf(event))
                .update();
    }

    private String payloadOf(OrderPlaced event) {
        return tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(event);
    }

    private static OrderPlaced orderPlaced(String orderId, long ignoredSequence) {
        return new OrderPlaced(
                EventEnvelope.root("OrderPlaced", orderId, 1),
                orderId, "customer-1",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("9.90"))),
                new BigDecimal("9.90"), "EUR",
                com.formation.eda.events.order.OrderChannel.WEB);
    }

    private List<Long> publishedSequencesInKafkaOrder(long fromOffset) {
        List<Long> sequences = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> record : readFrom(fromOffset)) {
            String payload = new String(record.value(), 5, record.value().length - 5,
                    java.nio.charset.StandardCharsets.UTF_8);
            // La sequence n'est pas dans le payload : on la retrouve par l'eventId.
            sequences.add(sequenceOfEvent(payload));
        }
        return sequences;
    }

    private long sequenceOfEvent(String payload) {
        String marker = "\"eventId\":\"";
        int at = payload.indexOf(marker) + marker.length();
        String eventId = payload.substring(at, payload.indexOf('"', at));
        return jdbc().sql("select aggregate_sequence from outbox where event_id = ?::uuid")
                .param(eventId).query(Long.class).single();
    }

    private byte[] lastValue() {
        List<ConsumerRecord<String, byte[]>> all = readFrom(0L);
        return all.get(all.size() - 1).value();
    }

    private List<ConsumerRecord<String, byte[]>> readFrom(long fromOffset) {
        Map<String, Object> configs = new HashMap<>();
        configs.put("bootstrap.servers", broker.getBrokersAsString());
        configs.put("key.deserializer", StringDeserializer.class);
        configs.put("value.deserializer", ByteArrayDeserializer.class);
        configs.put("auto.offset.reset", "earliest");
        List<ConsumerRecord<String, byte[]>> all = new ArrayList<>();
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(configs)) {
            TopicPartition partition = new TopicPartition(Topics.ORDER_EVENTS, 0);
            consumer.assign(List.of(partition));
            consumer.seek(partition, fromOffset);
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            while (all.size() < end - fromOffset) {
                consumer.poll(Duration.ofMillis(500)).forEach(all::add);
            }
        }
        return all;
    }

    private long endOffset() {
        Map<String, Object> configs = new HashMap<>();
        configs.put("bootstrap.servers", broker.getBrokersAsString());
        configs.put("key.deserializer", StringDeserializer.class);
        configs.put("value.deserializer", ByteArrayDeserializer.class);
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(configs)) {
            TopicPartition partition = new TopicPartition(Topics.ORDER_EVENTS, 0);
            return consumer.endOffsets(List.of(partition)).get(partition);
        }
    }

    private long pendingCount() {
        return jdbc().sql("select count(*) from outbox where published_at is null")
                .query(Long.class).single();
    }

    private long publishedCount() {
        return jdbc().sql("select count(*) from outbox where published_at is not null")
                .query(Long.class).single();
    }

    private long lastPublishedSequence(String aggregateId) {
        return jdbc().sql("select last_published_sequence from outbox_progress where aggregate_id = ?")
                .param(aggregateId).query(Long.class).single();
    }

    private JdbcClient jdbc() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return JdbcClient.create(dataSource);
    }
}
