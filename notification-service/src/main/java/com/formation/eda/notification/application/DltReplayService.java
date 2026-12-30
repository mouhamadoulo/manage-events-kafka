package com.formation.eda.notification.application;

import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.events.EventHeaders;
import com.formation.eda.kafka.reliability.HeaderReader;
import com.formation.eda.kafka.reliability.RetryTopology;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Inspection et rejeu selectif du dead letter topic.
 *
 * <p><b>Ce que le rejeu garantit, exactement.</b> Un message arrive en DLT apres un echec a vu
 * sa marque d'idempotence <b>effacee</b> (cf. {@code IdempotentRecordInterceptor}). Le rejeu le
 * <b>retraite</b> donc — c'est le but, sinon il ne servirait a rien. La propriete vraie est :
 * <b>rejouer deux fois ne produit qu'un effet</b>. Le premier rejeu traite et repose la marque,
 * le second est saute par le consumer. Ce service ne tient aucun historique de ses propres
 * appels : c'est {@code processed_event} qui arbitre, comme pour n'importe quelle autre
 * livraison.
 *
 * <p><b>Les octets sont republies tels quels.</b> Le consumer de lecture utilise un
 * {@link ByteArrayDeserializer}, et le message repart sur le topic metier sans etre decode.
 * Deux raisons : l'id de schema inscrit dans chaque message est <b>global</b> (verifie en
 * P2-T3 : les 4 sujets portent le meme id), donc des octets valides sur {@code .dlt} restent
 * valides sur le topic metier ; et un message dont la deserialisation avait echoue ne peut de
 * toute facon pas etre decode — le rejouer le renverra en DLT, ce qui est le comportement
 * correct.
 */
@Service
public class DltReplayService {

    /**
     * Borne dure. Un appel qui lirait 100 000 offsets tiendrait tout en memoire et bloquerait
     * le thread HTTP. Le rejeu est une operation d'administration ciblee, pas un outil de
     * migration.
     */
    public static final int MAX_OFFSETS_PER_CALL = 100;

    private static final Duration POLL = Duration.ofMillis(500);

    private static final Logger log = LoggerFactory.getLogger(DltReplayService.class);

    private final Map<String, Object> consumerConfigs;
    private final KafkaTemplate<String, byte[]> dltTemplate;
    private final TracePropagation tracePropagation;

    public DltReplayService(ConsumerFactory<?, ?> consumerFactory,
                            @Qualifier("byteArrayDltTemplate") KafkaTemplate<String, byte[]> dltTemplate,
                            TracePropagation tracePropagation) {
        this.dltTemplate = dltTemplate;
        this.consumerConfigs = rawConsumerConfigs(consumerFactory);
        this.tracePropagation = tracePropagation;
    }

    /** Ce qu'une demande de rejeu designe. */
    public record ReplayRequest(String topic, int partition, List<Long> offsets) {
    }

    /**
     * Ce qu'un rejeu a fait, offset par offset.
     *
     * @param scanned nombre de records effectivement LUS pour servir la demande. C'est une
     *        information d'exploitation : elle dit ce que l'appel a coute, et c'est la seule
     *        facon de verifier que la lecture reste bornee par les offsets demandes et non par
     *        la taille du log.
     */
    public record ReplayReport(int republished, List<Long> notFound, List<Long> rejected, int scanned) {
    }

    /**
     * Vue d'un message en DLT, telle qu'un operateur en a besoin pour decider.
     *
     * @param partition indispensable : {@link #replay(ReplayRequest)} prend une partition, et
     *        un offset seul est ambigu des que le topic en a plus d'une — l'offset 23 existe
     *        dans chacune. Sans ce champ, l'operateur devine, et le rejeu republie un AUTRE
     *        message que celui qu'il a regarde en annoncant {@code republished=1}.
     */
    public record DltRecordView(
            int partition,
            long offset,
            String key,
            String eventId,
            String originTopic,
            int retryStage,
            String exceptionType,
            String exceptionMessage,
            String failedAt) {
    }

    /**
     * Lit les derniers messages de {@code topic} sans rien consommer ni commiter.
     *
     * @param limit nombre maximum de messages rendus, borne a {@link #MAX_OFFSETS_PER_CALL}
     */
    public List<DltRecordView> peek(String topic, int limit) {
        int capped = Math.min(Math.max(limit, 1), MAX_OFFSETS_PER_CALL);
        List<DltRecordView> view = new ArrayList<>();

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerConfigs)) {
            List<TopicPartition> partitions = partitionsOf(consumer, topic);
            for (TopicPartition partition : partitions) {
                // Borne TOTALE et non par partition : `limit=100` sur un topic a 3 partitions
                // rendait 300 vues.
                int remaining = capped - view.size();
                if (remaining <= 0) {
                    break;
                }
                long end = consumer.endOffsets(List.of(partition)).get(partition);
                long begin = consumer.beginningOffsets(List.of(partition)).get(partition);
                if (end <= begin) {
                    continue;
                }
                // On remonte de `remaining` messages depuis la fin : ce qui interesse un
                // operateur devant une DLT, ce sont les echecs RECENTS.
                long from = Math.max(begin, end - remaining);
                consumer.assign(List.of(partition));
                consumer.seek(partition, from);
                // Borne par `capped` (100 au plus) : la liste de vues est donc bornee par
                // construction, contrairement au parcours de replay().
                scanRange(consumer, from, end, record -> {
                    view.add(viewOf(record));
                    return view.size() < capped;
                });
            }
        }
        return view;
    }

    /**
     * Republie les offsets demandes sur leur topic d'origine.
     *
     * @throws IllegalArgumentException si plus de {@link #MAX_OFFSETS_PER_CALL} offsets sont
     *         demandes
     */
    public ReplayReport replay(ReplayRequest request) {
        if (request.offsets() == null || request.offsets().isEmpty()) {
            throw new IllegalArgumentException("au moins un offset est requis");
        }
        if (request.offsets().size() > MAX_OFFSETS_PER_CALL) {
            throw new IllegalArgumentException(
                    "au plus " + MAX_OFFSETS_PER_CALL + " offsets par appel, recu "
                            + request.offsets().size());
        }
        // WHY ce controle explicite : un offset nul dans la liste faisait exploser le TreeSet
        // plus bas sur « Cannot invoke Comparable.compareTo because k1 is null », donc un 500
        // pour une requete que le client a mal formee. Un client qui serialise une variable
        // vide envoie exactement cela.
        if (request.offsets().stream().anyMatch(java.util.Objects::isNull)) {
            throw new IllegalArgumentException("offset nul dans la liste demandee");
        }

        Set<Long> wanted = new TreeSet<>(request.offsets());
        List<Long> notFound = new ArrayList<>();
        List<Long> rejected = new ArrayList<>();
        int republished = 0;

        TopicPartition partition = new TopicPartition(request.topic(), request.partition());

        int scanned = 0;

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerConfigs)) {
            // WHY verifier la partition AVANT tout appel de metadonnees : endOffsets() sur une
            // partition inexistante n'echoue pas, il ATTEND que le leader soit resolu —
            // jusqu'a default.api.timeout.ms. Le thread HTTP bloquait donc une minute avant de
            // rendre 500, pour une requete que l'on pouvait refuser immediatement.
            requireExistingPartition(consumer, partition);

            consumer.assign(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long begin = consumer.beginningOffsets(List.of(partition)).get(partition);

            // WHY lire les bornes AVANT de chercher : un offset au-dela de la fin du log
            // n'arrivera jamais, et poll() tournerait jusqu'au timeout du client HTTP.
            List<Long> reachable = new ArrayList<>();
            for (Long offset : wanted) {
                if (offset < begin || offset >= end) {
                    notFound.add(offset);
                } else {
                    reachable.add(offset);
                }
            }

            if (!reachable.isEmpty()) {
                // UNE SEULE passe, du plus petit offset demande au plus grand, et pas une
                // lecture par offset.
                //
                // WHY: la version precedente faisait `seek(offset)` puis lisait jusqu'a la FIN
                // DU LOG pour chaque offset. Rejouer l'offset 5 d'une DLT qui en contient
                // 50 000 chargeait 50 000 records en memoire, et la borne de 100 offsets
                // multipliait ce cout par 100 — alors que le javadoc du controleur annoncait
                // qu'un appel ne pouvait pas faire tourner la memoire du service.
                long first = reachable.get(0);
                long last = reachable.get(reachable.size() - 1);
                Set<Long> looking = new java.util.HashSet<>(reachable);
                int[] done = new int[1];

                consumer.seek(partition, first);
                // Traitement AU VOL, record par record : aucune accumulation. Une version
                // precedente bornait la plage lue mais la collectait d'abord dans une liste —
                // demander les offsets 0 et 49 999 chargeait les 50 000 records intermediaires,
                // et la borne de 100 offsets ne protegeait donc toujours rien.
                scanned = scanRange(consumer, first, last + 1, record -> {
                    if (!looking.remove(record.offset())) {
                        return true;
                    }
                    if (republish(record)) {
                        done[0]++;
                    } else {
                        rejected.add(record.offset());
                    }
                    // false = plus rien a chercher, on arrete le parcours.
                    return !looking.isEmpty();
                });
                republished = done[0];
                // Un offset compris dans les bornes mais jamais rendu : compacte, ou efface par
                // la retention entre la lecture des bornes et la lecture du record.
                notFound.addAll(looking);
            }
        }

        ReplayReport report = new ReplayReport(republished, notFound, rejected, scanned);
        log.info("rejeu depuis {}-{} : {}", request.topic(), request.partition(), report);
        return report;
    }

    /**
     * @throws IllegalArgumentException si la partition demandee n'existe pas sur ce topic
     */
    private static void requireExistingPartition(KafkaConsumer<String, byte[]> consumer,
                                                 TopicPartition partition) {
        List<TopicPartition> existing = partitionsOf(consumer, partition.topic());
        if (!existing.contains(partition)) {
            throw new IllegalArgumentException(
                    "partition " + partition.partition() + " inconnue sur " + partition.topic()
                            + " (partitions existantes : " + existing.size() + ")");
        }
    }

    /** @return {@code false} si le record a ete refuse. */
    private boolean republish(ConsumerRecord<String, byte[]> record) {
        String originTopic = HeaderReader.string(record.headers(), EventHeaders.ORIGIN_TOPIC);
        if (originTopic == null || originTopic.isBlank()) {
            // WHY refuser : sans topic d'origine, la seule destination « evidente » serait le
            // topic lu — donc la DLT elle-meme. Ce serait une boucle infinie alimentee par
            // l'operateur, un message de plus a chaque appel.
            log.warn("rejeu refuse, pas de header {} : {}-{} offset={}",
                    EventHeaders.ORIGIN_TOPIC, record.topic(), record.partition(), record.offset());
            return false;
        }
        // WHY verifier la VALEUR et pas seulement la presence : le header vient du message,
        // donc d'un producteur. Un x-origin-topic valant la DLT elle-meme — ou un etage de
        // retry — fait republier dedans, et c'est exactement la boucle infinie que le refus
        // ci-dessus existe pour empecher, atteinte par un autre chemin. Le meme controle est
        // deja juge necessaire EN LECTURE (motif du nom de topic cote controleur).
        if (RetryTopology.stageOf(originTopic) != 0) {
            log.warn("rejeu refuse, {} = {} n'est pas un topic metier : {}-{} offset={}",
                    EventHeaders.ORIGIN_TOPIC, originTopic, record.topic(),
                    record.partition(), record.offset());
            return false;
        }

        ProducerRecord<String, byte[]> republished =
                new ProducerRecord<>(originTopic, null, record.key(), record.value());

        // Seuls les headers de CONTRAT repartent. Les headers de diagnostic
        // (kafka_dlt-*, x-origin-*, x-retry-stage, x-failed-at) decrivent l'echec passe : les
        // recopier ferait croire au prochain echec que le message vient deja d'un etage de
        // retry, et x-origin-timestamp fausserait le calcul des echeances.
        copyHeader(record, republished, EventHeaders.EVENT_ID);
        copyHeader(record, republished, EventHeaders.EVENT_TYPE);
        copyHeader(record, republished, EventHeaders.CORRELATION_ID);
        // WHY le causationId repart lui aussi : un rejeu republie LE MEME evenement, pas un
        // nouveau. Son eventId est conserve deux lignes plus haut pour que l'idempotence
        // consumer le reconnaisse ; conserver sa cause est la meme exigence vue de l'arbre.
        // Le perdre ferait apparaitre, dans la trace de la saga, une racine supplementaire la
        // ou il n'y a eu qu'un echec rejoue.
        copyHeader(record, republished, EventHeaders.CAUSATION_ID);

        // WHY restaurer le contexte de trace du record rejoue (P11-T4) : le raisonnement est le
        // MEME que pour le causationId juste au-dessus, et il est encore plus necessaire ici.
        // Recopier le header `traceparent` ne suffirait pas — le template, etant observe,
        // REECRIT ce header avec le span courant. Sans restauration, le rejeu apparaitrait donc
        // comme une trace neuve, et l'operateur qui cherche « qu'est devenue la commande X »
        // trouverait une saga interrompue d'un cote et une publication orpheline de l'autre.
        // C'est le meme decouplage temporel que l'outbox, a une echelle plus grande : la DLT
        // garde 30 jours.
        String traceparent = HeaderReader.string(record.headers(), "traceparent");
        tracePropagation.publishWithin(traceparent, "dlt replay",
                () -> dltTemplate.send(republished).join());
        return true;
    }

    private static void copyHeader(ConsumerRecord<String, byte[]> from,
                                   ProducerRecord<String, byte[]> to, String name) {
        Header header = from.headers().lastHeader(name);
        if (header != null) {
            to.headers().add(name, header.value());
        }
    }

    private DltRecordView viewOf(ConsumerRecord<String, byte[]> record) {
        return new DltRecordView(
                record.partition(),
                record.offset(),
                record.key(),
                HeaderReader.string(record.headers(), EventHeaders.EVENT_ID),
                HeaderReader.string(record.headers(), EventHeaders.ORIGIN_TOPIC),
                HeaderReader.intValue(record.headers(), EventHeaders.RETRY_STAGE, -1),
                HeaderReader.string(record.headers(), "kafka_dlt-exception-fqcn"),
                HeaderReader.string(record.headers(), "kafka_dlt-exception-message"),
                HeaderReader.string(record.headers(), EventHeaders.FAILED_AT));
    }

    /**
     * Parcourt les records de {@code from} (inclus) a {@code toExclusive} en appelant
     * {@code visitor} sur chacun, et s'arrete des que celui-ci rend {@code false}, que la borne
     * haute est atteinte, ou sur deux polls vides.
     *
     * <p><b>Rien n'est accumule.</b> Deux versions precedentes ont echoue sur ce point : la
     * premiere lisait jusqu'a la fin du log quelle que soit la plage utile ; la seconde bornait
     * la plage mais la collectait dans une liste avant de filtrer. Dans les deux cas, le cout en
     * memoire d'un appel dependait de la taille du topic et non de ce qui avait ete demande —
     * alors que c'est la seule protection que le controleur annonce.
     *
     * @param visitor rend {@code false} pour arreter le parcours
     * @return le nombre de records parcourus
     */
    private int scanRange(KafkaConsumer<String, byte[]> consumer, long from, long toExclusive,
                          java.util.function.Predicate<ConsumerRecord<String, byte[]>> visitor) {
        int scanned = 0;
        long highestSeen = from - 1;
        int emptyPolls = 0;
        while (emptyPolls < 2 && highestSeen < toExclusive - 1) {
            ConsumerRecords<String, byte[]> records = consumer.poll(POLL);
            if (records.isEmpty()) {
                emptyPolls++;
                continue;
            }
            emptyPolls = 0;
            for (ConsumerRecord<String, byte[]> record : records) {
                if (record.offset() >= toExclusive) {
                    return scanned;
                }
                scanned++;
                highestSeen = Math.max(highestSeen, record.offset());
                if (!visitor.test(record)) {
                    return scanned;
                }
            }
        }
        return scanned;
    }

    private static List<TopicPartition> partitionsOf(KafkaConsumer<String, byte[]> consumer, String topic) {
        return consumer.partitionsFor(topic).stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .toList();
    }

    /**
     * Configuration du consumer de lecture, derivee de celle du service.
     *
     * <p>Deux differences, et elles comptent toutes les deux :
     * <ul>
     *   <li><b>aucun {@code group.id}</b> — la lecture se fait par {@code assign} + {@code seek},
     *       donc elle ne commite aucun offset, ne declenche aucun rebalancing, et ne laisse
     *       aucune trace cote broker ;
     *   <li><b>deserialiseurs bruts</b> — les octets ne sont jamais decodes.
     * </ul>
     */
    private static Map<String, Object> rawConsumerConfigs(ConsumerFactory<?, ?> consumerFactory) {
        Map<String, Object> configs = new HashMap<>(consumerFactory.getConfigurationProperties());
        configs.remove(ConsumerConfig.GROUP_ID_CONFIG);
        configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // Defaut 60 s. Une requete d'administration qui bloque une minute sur une metadonnee
        // introuvable est indiscernable d'un service en panne, cote appelant.
        configs.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        configs.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        // Les proprietes du deserialiseur JSON Schema n'ont plus de sens ici et certaines
        // feraient echouer la construction du consumer brut.
        configs.keySet().removeIf(key -> key.startsWith("spring.deserializer") || key.startsWith("json."));
        return configs;
    }
}
