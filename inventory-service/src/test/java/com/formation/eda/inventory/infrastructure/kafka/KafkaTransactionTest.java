package com.formation.eda.inventory.infrastructure.kafka;

import com.formation.eda.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Ce qu'une transaction Kafka fait reellement, sur un broker.
 *
 * <p>Les tests de cablage d'{@code InventoryServiceApplicationTest} verifient que le producteur est
 * transactionnel. Celui-ci verifie que cela <b>sert a quelque chose</b> : qu'un envoi abandonne
 * reste invisible a un consumer en {@code read_committed}, alors qu'il est <b>bel et bien dans la
 * partition</b>, comme le montre un consumer en {@code read_uncommitted}.
 *
 * <p><b>La distinction centrale de la phase.</b> Une transaction abandonnee n'efface rien : le
 * record est ecrit, a son offset, et un <b>marqueur d'abandon</b> ecrit apres lui dit au consumer
 * de le sauter. L'atomicite est donc une propriete de <b>lecture</b>, pas d'ecriture — et c'est
 * pour cela que {@code isolation.level} doit etre pose sur chaque consumer aval (P7-T3). Un seul
 * consumer reste en {@code read_uncommitted} (le defaut) et toute la garantie tombe, sans un mot.
 * Les offsets ne sont pas recycles non plus : l'abandon en consomme, donc la numerotation saute.
 *
 * <p><b>WHY ce test n'assert PAS la presence du record abandonne, alors que c'est le fait le plus
 * parlant.</b> Il l'a fait, et c'etait instable : vert en lancant ce seul module (12 s), timeout a
 * 20 s dans le build complet, sans rien de change. Trois versions du lecteur ont ete payees avant
 * d'arriver la, chacune produisant une affirmation fausse <b>sur Kafka</b> plutot qu'un echec
 * reconnaissable (un seul {@code poll} qui tronque ; une borne {@code endOffsets} lue trop tot qui
 * rend une liste vide ; cf. {@code read}). Un test instable sur une propriete vraie est pire
 * qu'inutile : il finit par etre desactive, et il entraine avec lui les assertions qui, elles,
 * tiennent. Ce test ne garde donc que la <b>garantie</b> — invisible en {@code read_committed} —
 * et la rend non triviale par une <b>sentinelle commitee apres</b> l'abandon : la voir prouve que
 * la lecture a depasse l'offset du record abandonne.
 */
@SpringBootTest(properties = {
        "spring.flyway.enabled=false",
        // Les conteneurs du service n'ont rien a faire ici : ce test produit et lit lui-meme.
        "spring.kafka.listener.auto-startup=false",
        "eda.outbox.initial-delay=1h",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.properties.schema.registry.url=mock://inventory-tx"})
@EmbeddedKafka(
        topics = KafkaTransactionTest.TOPIC,
        partitions = 1,
        // WHY ces deux proprietes de BROKER : les defauts de Kafka sont 3 et 2, et
        // EmbeddedKafkaKraftBroker ne force que offsets.topic.replication.factor (verifie par
        // javap). Sur un broker unique, __transaction_state ne pourrait donc pas etre cree :
        // initTransactions() attendrait max.block.ms puis leverait un TimeoutException qui ne
        // mentionne ni la replication ni le topic interne. L'infra docker les pose deja (P0).
        brokerProperties = {
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1"})
class KafkaTransactionTest {

    static final String TOPIC = Topics.LAB_TRANSACTIONS;

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    private static final Duration READ_BUDGET = Duration.ofSeconds(10);
    private static final int EMPTY_POLLS_BEFORE_STOP = 3;

    @Autowired
    private ProducerFactory<?, ?> producerFactory;

    @Autowired
    private Environment environment;

    private KafkaTemplate<String, String> template;

    private KafkaTemplate<String, String> template() {
        if (template == null) {
            // WHY copyWithConfigurationOverride et non une fabrique neuve a partir de
            // getConfigurationProperties() : seule cette methode reporte transactional.id (elle
            // appelle ensureExistingTransactionIdPrefixInProperties, et c'est le CONSTRUCTEUR de
            // DefaultKafkaProducerFactory qui lit la cle puis la retire ; verifie par javap -c).
            // Une fabrique construite a partir des proprietes copiees serait NON transactionnelle,
            // et ce test passerait au vert en ne testant rien.
            template = new KafkaTemplate<>(typed(producerFactory.copyWithConfigurationOverride(Map.of(
                    KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))));
        }
        return template;
    }

    @AfterEach
    void closeTemplate() {
        if (template != null) {
            template.destroy();
            template = null;
        }
    }

    @Test
    @DisplayName("le producteur du service est bien transactionnel dans ce contexte")
    void theProducerIsTransactional() {
        assertThat(producerFactory.transactionCapable())
                .as("sans transaction-id-prefix, tout le reste de ce test ne prouverait rien")
                .isTrue();
        assertThat(template().isTransactional()).isTrue();
    }

    @Test
    @DisplayName("une transaction commitee est lue par un consumer read_committed")
    void aCommittedTransactionIsVisible() {
        String value = "commit-" + System.nanoTime();

        template().executeInTransaction(operations -> {
            operations.send(TOPIC, "k", value);
            return null;
        });

        // WHY une attente meme pour un commit : le retour d'executeInTransaction signifie que le
        // broker a accepte le commit, pas qu'un consumer neuf le verra a l'instant. Une assertion
        // directe a echoue sur une liste VIDE pendant ce build.
        await().atMost(Duration.ofSeconds(20))
                .untilAsserted(() -> assertThat(read("read_committed")).contains(value));
    }

    @Test
    @DisplayName("un record abandonne n'est jamais livre a un consumer read_committed")
    void anAbortedRecordIsNeverDeliveredToCommittedReaders() {
        String aborted = "abandon-" + System.nanoTime();
        String sentinel = "sentinelle-" + System.nanoTime();

        // WHY lever plutot qu'appeler abortTransaction() : c'est le chemin reel. Une exception qui
        // remonte d'un listener est ce qui annule la transaction en production, et
        // executeInTransaction la propage apres avoir abandonne.
        try {
            template().executeInTransaction(operations -> {
                operations.send(TOPIC, "k", aborted);
                throw new IllegalStateException("echec volontaire");
            });
        } catch (IllegalStateException expected) {
            // attendu
        }

        // La sentinelle est commitee APRES l'abandon : la voir prouve que la lecture est allee
        // au-dela de l'offset du record abandonne. Sans elle, « ne contient pas » serait vrai d'une
        // lecture qui n'a rien lu du tout.
        template().executeInTransaction(operations -> {
            operations.send(TOPIC, "k", sentinel);
            return null;
        });

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            List<String> view = read("read_committed");
            assertThat(view)
                    .as("la lecture doit avoir atteint la fin du topic pour que l'absence compte")
                    .contains(sentinel);
            assertThat(view)
                    .as("c'est le niveau d'isolation du CONSUMER qui realise l'atomicite")
                    .doesNotContain(aborted);
        });
    }

    /**
     * Lit tout le topic depuis le debut, avec le niveau d'isolation demande.
     *
     * <p>WHY des sondages REPETES jusqu'a l'epuisement, et non un seul {@code poll} ni une borne
     * calculee : les deux formes plus simples ont echoue, chacune en se faisant passer pour un fait
     * sur Kafka.
     *
     * <ol>
     *   <li>Un seul {@code poll} apres {@code seekToBeginning} rend <b>un lot</b>, pas le topic. Il
     *       se comporte correctement tant qu'il n'y a qu'un ou deux records, puis tronque en
     *       silence — d'ou deux conclusions successives fausses sur le sort d'un record abandonne.
     *   <li>Boucler {@code while (position < endOffsets)} semble regler cela, et introduit une
     *       <b>course</b> : la borne est lue une fois, juste apres l'ecriture, et vaut encore 0 —
     *       la boucle ne s'execute pas et la methode rend une liste <b>vide</b>. Ce n'est pas
     *       theorique : le test du commit a echoue ainsi sur {@code []}.
     * </ol>
     *
     * <p>Retenu : sonder jusqu'a {@code EMPTY_POLLS_BEFORE_STOP} lots vides d'affilee, borne par le
     * temps. Les offsets d'une transaction abandonnee et de ses marqueurs ne sont jamais livres, il
     * n'y a donc aucune borne d'offset fiable a atteindre — seule l'absence de nouveaux records
     * dit que la lecture est finie. Et toute assertion de PRESENCE reste enveloppee dans un
     * {@code await} chez l'appelant : ce lecteur dit ce qui est visible maintenant, pas ce qui le
     * sera.
     */
    private List<String> read(String isolationLevel) {
        Map<String, Object> configs = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                environment.getRequiredProperty("spring.kafka.bootstrap-servers"),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolationLevel,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Sans group.id et par assign() : ce consumer ne rejoint aucun groupe, ne commite rien, et
        // ne perturbe donc pas les offsets du service.
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(configs)) {
            TopicPartition partition = new TopicPartition(TOPIC, 0);
            List<TopicPartition> partitions = List.of(partition);
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);

            List<String> values = new ArrayList<>();
            int emptyPolls = 0;
            long deadline = System.nanoTime() + READ_BUDGET.toNanos();
            while (emptyPolls < EMPTY_POLLS_BEFORE_STOP && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(POLL_TIMEOUT);
                if (batch.isEmpty()) {
                    emptyPolls++;
                } else {
                    emptyPolls = 0;
                    batch.forEach(record -> values.add(record.value()));
                }
            }
            return List.copyOf(values);
        }
    }

    @SuppressWarnings("unchecked")
    private static ProducerFactory<String, String> typed(ProducerFactory<?, ?> factory) {
        return (ProducerFactory<String, String>) factory;
    }
}
