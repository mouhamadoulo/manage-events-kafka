package com.formation.eda.inventory.api;

import com.formation.eda.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Banc de mesure du cout de l'exactly-once (P7-T5). <b>Profil {@code lab} uniquement.</b>
 *
 * <p>La tache demande « le debit avec et sans transactions ». Prise au pied de la lettre, elle a
 * deux pieges, et ce sont eux qui dictent la forme de cet outil.
 *
 * <p><b>Piege 1 : « sans transactions » ne designe pas UN scenario.</b> Un producteur transactionnel
 * force {@code enable.idempotence=true}, donc {@code acks=all}, {@code retries>0} et
 * {@code max.in.flight<=5}. Comparer un producteur transactionnel a un producteur par defaut
 * reviendrait donc a mettre sur le dos des transactions le cout de la <b>durabilite</b> et de la
 * <b>deduplication</b>, qui n'ont rien a voir avec elles. D'ou trois scenarios et non deux :
 * <ul>
 *   <li>{@link Mode#PLAIN} — {@code acks=1}, idempotence desactivee : le plancher, au-moins-une-fois
 *       sans garantie d'ordre ni de non-duplication ;</li>
 *   <li>{@link Mode#IDEMPOTENT} — {@code acks=all} + idempotence, sans transaction : <b>c'est le
 *       vrai temoin</b>, celui qui ne differe du suivant que par les transactions ;</li>
 *   <li>{@link Mode#TRANSACTIONAL} — le meme, plus {@code beginTransaction} /
 *       {@code commitTransaction} tous les {@code txSize} records.</li>
 * </ul>
 * L'ecart PLAIN → IDEMPOTENT est le prix de la durabilite ; l'ecart IDEMPOTENT → TRANSACTIONAL est
 * le prix des transactions, et lui seul repond a P7-T5.
 *
 * <p><b>Piege 2 : une mesure unique ment.</b> CLAUDE.md §5 le consigne deux fois — la premiere
 * rafale paie le JIT et la resolution du schema (773 msg/s contre 20 408 ensuite), et « la
 * dispersion entre essais d'un meme scenario depasse souvent l'ecart entre scenarios ». D'ou
 * {@code warmup} (essais jetes) et {@code repeats} (essais retenus), et un resultat qui porte sa
 * propre dispersion : voir {@link ThroughputStats}.
 *
 * <p><b>Ce que le cout des transactions est, mecaniquement.</b> Par transaction, le producteur paie
 * un aller-retour {@code AddPartitionsToTxn} au coordinateur, un {@code EndTxn}, et le coordinateur
 * ecrit un marqueur de controle <b>par partition touchee</b>. Ce cout est <b>fixe par transaction</b>
 * et non par record : il s'amortit donc sur {@code txSize}. Mesurer une seule valeur de
 * {@code txSize} n'apprendrait rien ; {@code /sweep} balaie une suite geometrique, et c'est la forme
 * de la courbe qui est la lecon.
 *
 * <p><b>WHY un prefixe transactionnel a part</b> ({@code ...lab-bench-}) : deux fabriques qui
 * partagent un prefixe mintent le meme {@code transactional.id} dans la meme JVM et se barrierent
 * (CLAUDE.md §5). Le banc doit rester etanche au producteur de la saga et a celui de P7-T4.
 *
 * <p><b>WHY un topic a part</b> : voir {@link Topics#LAB_THROUGHPUT}.
 *
 * <p>Comme tout le laboratoire, cet outil ecrit en masse dans Kafka sans la moindre authentification
 * (l'infra locale est en PLAINTEXT, CLAUDE.md §1) : il n'existe que sous profil {@code lab}.
 */
@RestController
@RequestMapping("/lab/eos")
@Profile("lab")
public class LabEosBenchmarkController {

    private static final Logger log = LoggerFactory.getLogger(LabEosBenchmarkController.class);

    private static final int MAX_COUNT = 200_000;
    private static final int MAX_RUNS = 20;

    /** Les trois reglages compares. Voir le javadoc de la classe pour le pourquoi du troisieme. */
    public enum Mode {
        /** {@code acks=1}, idempotence desactivee : le plancher. */
        PLAIN,
        /** {@code acks=all} + idempotence, sans transaction : le temoin de TRANSACTIONAL. */
        IDEMPOTENT,
        /** IDEMPOTENT + une transaction tous les {@code txSize} records. */
        TRANSACTIONAL
    }

    private final String bootstrapServers;
    private final String transactionIdPrefix;

    public LabEosBenchmarkController(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            @Value("${spring.kafka.producer.transaction-id-prefix}") String transactionIdPrefix) {
        this.bootstrapServers = bootstrapServers;
        this.transactionIdPrefix = transactionIdPrefix;
    }

    /** Le resultat d'un scenario : son reglage, et ce qu'il a mesure. */
    public record ScenarioResult(
            String scenario,
            Mode mode,
            String acks,
            boolean idempotence,
            Integer txSize,
            Integer transactionsPerRun,
            int payloadBytes,
            int warmupRuns,
            ThroughputStats stats) {
    }

    /**
     * Un scenario, {@code warmup + repeats} fois.
     *
     * @param count        records par essai
     * @param mode         le reglage compare
     * @param txSize       records par transaction ; ignore hors {@link Mode#TRANSACTIONAL}
     * @param warmup       essais jetes avant de mesurer. <b>Jamais 0 par defaut</b> : le premier
     *                     essai paie le JIT et l'etablissement des connexions.
     * @param repeats      essais retenus
     * @param payloadBytes taille de la valeur, identique dans tous les scenarios
     */
    @PostMapping("/produce")
    public ScenarioResult produce(
            @RequestParam(defaultValue = "20000") int count,
            @RequestParam(defaultValue = "TRANSACTIONAL") Mode mode,
            @RequestParam(defaultValue = "100") int txSize,
            @RequestParam(defaultValue = "1") int warmup,
            @RequestParam(defaultValue = "3") int repeats,
            @RequestParam(defaultValue = "200") int payloadBytes) {

        checkRange(count, 1, MAX_COUNT, "count");
        checkRange(txSize, 1, MAX_COUNT, "txSize");
        checkRange(warmup, 0, MAX_RUNS, "warmup");
        checkRange(repeats, 1, MAX_RUNS, "repeats");
        checkRange(payloadBytes, 1, 100_000, "payloadBytes");

        return runScenario(count, mode, txSize, warmup, repeats, payloadBytes);
    }

    /** Ce qu'un balayage a compare, dans l'ordre d'execution. */
    public record SweepResult(
            int count,
            int payloadBytes,
            int warmupRuns,
            int measuredRuns,
            String topic,
            List<ScenarioResult> scenarios,
            Map<String, Object> reading) {
    }

    /**
     * Le balayage complet : les deux temoins, puis TRANSACTIONAL pour chaque taille de transaction.
     *
     * <p>WHY un seul endpoint pour tout : les scenarios doivent s'enchainer dans la <b>meme</b> JVM
     * deja chaude et sur le <b>meme</b> broker, sinon l'ecart mesure contient la difference d'etat
     * de la machine. C'est aussi la seule facon de produire un tableau qu'on puisse recopier tel
     * quel dans {@code docs/TASKS.md} sans rapprocher a la main des appels separes.
     *
     * @param txSizes tailles de transaction a balayer, separees par des virgules
     */
    @PostMapping("/sweep")
    public SweepResult sweep(
            @RequestParam(defaultValue = "20000") int count,
            @RequestParam(defaultValue = "1,10,100,1000") String txSizes,
            @RequestParam(defaultValue = "1") int warmup,
            @RequestParam(defaultValue = "3") int repeats,
            @RequestParam(defaultValue = "200") int payloadBytes) {

        checkRange(count, 1, MAX_COUNT, "count");
        checkRange(warmup, 0, MAX_RUNS, "warmup");
        checkRange(repeats, 1, MAX_RUNS, "repeats");
        checkRange(payloadBytes, 1, 100_000, "payloadBytes");

        List<Integer> sizes = Arrays.stream(txSizes.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(Integer::parseInt)
                .peek(s -> checkRange(s, 1, MAX_COUNT, "txSizes"))
                .toList();
        if (sizes.isEmpty()) {
            throw new IllegalArgumentException("txSizes ne doit pas etre vide");
        }

        List<ScenarioResult> scenarios = new ArrayList<>();
        scenarios.add(runScenario(count, Mode.PLAIN, 1, warmup, repeats, payloadBytes));
        scenarios.add(runScenario(count, Mode.IDEMPOTENT, 1, warmup, repeats, payloadBytes));
        for (int size : sizes) {
            scenarios.add(runScenario(count, Mode.TRANSACTIONAL, size, warmup, repeats, payloadBytes));
        }

        return new SweepResult(count, payloadBytes, warmup, repeats, Topics.LAB_THROUGHPUT,
                scenarios, howToRead(scenarios));
    }

    /**
     * La phrase que le tableau ne dit pas tout seul : l'ecart entre scenarios vaut-il plus que le
     * bruit d'un scenario ?
     *
     * <p>WHY la mettre dans la reponse plutot que dans un commentaire : c'est exactement la
     * conclusion que le piege de la phase 3 a fait rater une fois.
     */
    private static Map<String, Object> howToRead(List<ScenarioResult> scenarios) {
        long worstSpread = scenarios.stream()
                .mapToLong(s -> s.stats().spreadPercent())
                .max().orElse(0);
        ScenarioResult witness = scenarios.stream()
                .filter(s -> s.mode() == Mode.IDEMPOTENT)
                .findFirst().orElse(null);

        Map<String, Object> reading = new LinkedHashMap<>();
        reading.put("worstSpreadPercent", worstSpread);
        reading.put("avertissement", "tout ecart entre scenarios inferieur a " + worstSpread
                + " % est du bruit : c'est la dispersion observee DANS un scenario");
        if (witness != null) {
            long base = witness.stats().medianMessagesPerSecond();
            Map<String, Object> cost = new LinkedHashMap<>();
            for (ScenarioResult s : scenarios) {
                if (s.mode() != Mode.TRANSACTIONAL) {
                    continue;
                }
                long median = s.stats().medianMessagesPerSecond();
                cost.put("txSize=" + s.txSize(),
                        (base == 0 ? 0 : (base - median) * 100L / base) + " % de debit en moins");
            }
            reading.put("temoinIdempotentMsgPerSec", base);
            reading.put("coutDesTransactions", cost);
        }
        return reading;
    }

    private ScenarioResult runScenario(int count, Mode mode, int txSize,
                                       int warmup, int repeats, int payloadBytes) {

        String payload = "x".repeat(payloadBytes);
        boolean transactional = mode == Mode.TRANSACTIONAL;
        String prefix = transactional
                ? transactionIdPrefix + "lab-bench-" + txSize + "-"
                : null;

        DefaultKafkaProducerFactory<String, String> factory = producerFactory(mode, prefix);
        // WHY le producteur est cree HORS de la zone chronometree : createProducer() appelle
        // initTransactions() quand la fabrique porte un prefixe (CLAUDE.md §5), soit un aller-retour
        // au coordinateur de transaction. C'est un cout de DEMARRAGE, paye une fois par processus ;
        // l'inclure dans une rafale de 20 000 records le ferait passer pour un cout de debit.
        Producer<String, String> producer = factory.createProducer();

        List<Long> measured = new ArrayList<>(repeats);
        try {
            for (int run = 0; run < warmup + repeats; run++) {
                boolean counts = run >= warmup;
                long durationMs = oneRun(producer, count, txSize, transactional, payload,
                        (counts ? "m" : "w") + run);
                if (counts) {
                    measured.add(durationMs);
                }
                log.info("scenario {} txSize={} essai {} ({}) : {} ms",
                        mode, transactional ? txSize : null, run, counts ? "mesure" : "echauffement",
                        durationMs);
            }
        } finally {
            producer.close();
            factory.destroy();
        }

        return new ScenarioResult(
                transactional ? mode + "(txSize=" + txSize + ")" : mode.name(),
                mode,
                mode == Mode.PLAIN ? "1" : "all",
                mode != Mode.PLAIN,
                transactional ? txSize : null,
                transactional ? (count + txSize - 1) / txSize : null,
                payloadBytes,
                warmup,
                ThroughputStats.of(count, measured));
    }

    /** Un essai : {@code count} records envoyes et rendus durables. Rend sa duree en millisecondes. */
    private long oneRun(Producer<String, String> producer, int count, int txSize,
                        boolean transactional, String payload, String tag) {
        long start = System.nanoTime();
        if (transactional) {
            int sent = 0;
            while (sent < count) {
                int chunk = Math.min(txSize, count - sent);
                producer.beginTransaction();
                for (int i = 0; i < chunk; i++) {
                    producer.send(record(tag, sent + i, payload));
                }
                // commitTransaction() rend la transaction durable : il vide le buffer, attend les
                // accuses, puis EndTxn. Aucun flush() a ajouter — et surtout aucun a OUBLIER dans
                // l'autre branche, sinon les deux scenarios ne mesureraient pas la meme chose.
                producer.commitTransaction();
                sent += chunk;
            }
        } else {
            for (int i = 0; i < count; i++) {
                producer.send(record(tag, i, payload));
            }
            // WHY flush() et non la somme des futures : sans lui, on mesurerait le temps de REMPLIR
            // le buffer du producteur, pas celui de faire accuser les records. Un envoi dont on
            // ignore le sort echoue en silence (CLAUDE.md §5) ; ici flush() propage l'echec de
            // livraison en exception, ce qui est exactement ce qu'on veut d'un banc de mesure.
            producer.flush();
        }
        return (System.nanoTime() - start) / 1_000_000;
    }

    private static ProducerRecord<String, String> record(String tag, int index, String payload) {
        // Cle variable : avec 3 partitions, une cle constante enverrait tout sur une seule et le
        // commit n'ecrirait qu'un marqueur au lieu de trois. Ce serait sous-estimer le cout mesure.
        return new ProducerRecord<>(Topics.LAB_THROUGHPUT, tag + "-" + index, payload);
    }

    /** Ce qu'une relecture complete du topic a coute, pour un niveau d'isolation donne. */
    public record ReadResult(
            String topic,
            String isolationLevel,
            long records,
            long durationMs,
            long recordsPerSecond,
            int partitions,
            long emptyPollsBeforeStopping) {
    }

    /**
     * Relit le topic du banc de bout en bout, avec le niveau d'isolation demande.
     *
     * <p>WHY cet endpoint : le cout de l'EOS ne s'arrete pas au producteur. Un
     * {@code read_committed} ne peut rien livrer au-dela du dernier offset stable, et les marqueurs
     * de controle occupent le log et la bande passante de fetch sans jamais etre livres au client.
     * Comparer les deux niveaux sur <b>le meme log</b> est la seule facon de chiffrer cette part.
     *
     * <p><b>WHY {@code assign} et non {@code subscribe}</b> : rejoindre un groupe coute une
     * negociation avec le coordinateur, et un consumer tue de force reste membre ~45 s
     * (CLAUDE.md §5). Rien de tout cela n'a de rapport avec ce qu'on mesure.
     *
     * <p><b>WHY « N lots vides d'affilee » et non une borne d'offset</b> : CLAUDE.md §5 consigne les
     * deux formes naives payees en phase 7 — un seul {@code poll()} rend un lot et non le topic, et
     * {@code while (position < endOffsets)} introduit une course sur une borne lue trop tot. Il
     * n'existe d'ailleurs pas de borne fiable, les offsets des records abandonnes et des marqueurs
     * n'etant jamais livres.
     */
    @PostMapping("/read")
    public ReadResult read(
            @RequestParam(defaultValue = "read_committed") String isolationLevel,
            @RequestParam(defaultValue = "3") int emptyPolls,
            @RequestParam(defaultValue = "120000") int timeoutMs) {

        if (!isolationLevel.equals("read_committed") && !isolationLevel.equals("read_uncommitted")) {
            throw new IllegalArgumentException(
                    "isolationLevel doit valoir read_committed ou read_uncommitted");
        }
        checkRange(emptyPolls, 1, 100, "emptyPolls");
        checkRange(timeoutMs, 1_000, 600_000, "timeoutMs");

        Map<String, Object> configs = new HashMap<>();
        configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, isolationLevel);
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Groupe jetable : ce consumer ne doit rien laisser derriere lui, et surtout pas un offset
        // commite qui fausserait la mesure suivante.
        configs.put(ConsumerConfig.GROUP_ID_CONFIG, "lab-eos-read-" + UUID.randomUUID());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(configs)) {
            List<PartitionInfo> infos = consumer.partitionsFor(Topics.LAB_THROUGHPUT);
            List<TopicPartition> partitions = infos.stream()
                    .map(i -> new TopicPartition(i.topic(), i.partition()))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            // Un premier poll hors chronometre : il etablit les connexions et resout les
            // metadonnees. Sans cela, la mesure contient un cout de demarrage, exactement comme la
            // premiere rafale cote producteur.
            consumer.poll(Duration.ofMillis(500));
            consumer.seekToBeginning(partitions);

            long records = 0;
            int consecutiveEmpty = 0;
            long start = System.nanoTime();
            long deadline = start + timeoutMs * 1_000_000L;
            while (consecutiveEmpty < emptyPolls && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                if (batch.isEmpty()) {
                    consecutiveEmpty++;
                } else {
                    consecutiveEmpty = 0;
                    records += batch.count();
                }
            }
            // Les lots vides de la fin ne sont pas du travail : les laisser dans la duree ferait
            // baisser le debit d'autant, et d'autant PLUS que le topic est petit.
            long durationMs = Math.max(1L,
                    (System.nanoTime() - start) / 1_000_000 - (long) consecutiveEmpty * 500L);

            return new ReadResult(Topics.LAB_THROUGHPUT, isolationLevel, records, durationMs,
                    records * 1000L / durationMs, partitions.size(), consecutiveEmpty);
        }
    }

    private DefaultKafkaProducerFactory<String, String> producerFactory(Mode mode, String prefix) {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Compression desactivee dans TOUS les scenarios : elle deplace le cout vers le CPU et sa
        // variabilite noierait l'effet cherche. Ce n'est pas un reglage de production.
        configs.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "none");
        if (mode == Mode.PLAIN) {
            configs.put(ProducerConfig.ACKS_CONFIG, "1");
            configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
            configs.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        } else {
            // IDEMPOTENT et TRANSACTIONAL doivent etre IDENTIQUES ici : c'est ce qui fait que leur
            // ecart ne contient que les transactions. Un producteur transactionnel imposerait de
            // toute facon ces valeurs, donc les poser explicitement ne change rien pour lui — mais
            // les poser sur le temoin, si.
            configs.put(ProducerConfig.ACKS_CONFIG, "all");
            configs.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
            configs.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        }

        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(configs);
        if (prefix != null) {
            // Un prefixe PAR txSize : le suffixe est un compteur par fabrique, donc deux fabriques
            // d'un meme prefixe mintent le meme transactional.id et la seconde barriere la premiere
            // (CLAUDE.md §5). Les scenarios d'un balayage se suivent dans la meme JVM.
            factory.setTransactionIdPrefix(prefix);
        }
        return factory;
    }

    private static void checkRange(int value, int min, int max, String name) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(
                    name + " doit etre entre " + min + " et " + max + " (recu " + value + ")");
        }
    }
}
