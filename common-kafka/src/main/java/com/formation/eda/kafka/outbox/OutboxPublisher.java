package com.formation.eda.kafka.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

/**
 * La boucle de publication : choisit <b>quelles</b> lignes publier et <b>dans quel ordre</b>,
 * puis délègue chaque ligne à {@link OutboxRowPublisher}.
 *
 * <p><b>Aucune transaction ici, et c'est délibéré.</b> La transaction est par ligne, dans
 * {@link OutboxRowPublisher}, pour deux raisons :
 * <ul>
 *   <li>une transaction par lot annulerait les lignes déjà publiées quand la n-ième échoue. Une
 *       ligne empoisonnée en position 100 ferait alors republier les 99 précédentes <b>à chaque
 *       tour de polling</b>, indéfiniment. La phase 4 déduplique l'effet métier, pas le débit :
 *       le topic, la rétention et le lag des consumers encaisseraient un flot permanent que
 *       rien n'arrêterait, et la métrique d'âge ne le montrerait pas ;
 *   <li>une transaction de lot resterait ouverte pendant tous les appels réseau du lot, tenant
 *       une connexion et jusqu'à 100 verrous de ligne.
 * </ul>
 *
 * <p><b>WHY deux beans et non deux méthodes de la même classe.</b> Si cette classe appelait son
 * propre {@code publishOne()} annoté {@code @Transactional}, l'auto-invocation contournerait le
 * proxy Spring et la transaction par ligne <b>n'existerait pas</b> — sans aucun signal, comme
 * un {@code @Transactional} sur une méthode non publique. Le découpage en deux beans rend
 * l'appel inter-proxy obligatoire, donc la transaction réelle.
 *
 * <p><b>La garantie d'ordre.</b> Une ligne n'est publiée que si sa séquence est exactement la
 * suivante attendue pour son agrégat. S'il manque la séquence 2, les 3, 4, 5 attendent — même
 * si elles sont visibles. C'est l'inverse du choix de la phase 4 : un consumer ne doit pas
 * bloquer sa partition, un publisher <b>doit</b> bloquer son agrégat, parce que personne
 * n'attend derrière lui et que l'ordre des offsets Kafka ne se corrige pas après coup.
 */
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository repository;
    private final OutboxRowPublisher rowPublisher;
    private final OutboxQuarantine quarantine;
    private final int batchSize;

    public OutboxPublisher(OutboxRepository repository,
                           OutboxRowPublisher rowPublisher,
                           OutboxQuarantine quarantine,
                           int batchSize) {
        this.repository = repository;
        this.rowPublisher = rowPublisher;
        this.quarantine = quarantine;
        this.batchSize = batchSize;
    }

    /**
     * Un tour de publication. Rend la main dès qu'il n'y a plus de ligne contiguë à publier.
     *
     * <p>Appelée par l'ordonnanceur, sur un thread unique et nommé (cf.
     * {@code OutboxConfiguration}) : l'ordre des séquences est donc l'ordre de publication.
     */
    public void publishPending() {
        List<OutboxRecord> candidates = repository.pendingCandidates(batchSize);
        if (candidates.isEmpty()) {
            return;
        }

        Set<String> stalled = new HashSet<>();
        Map<String, Long> expected = new LinkedHashMap<>();

        for (OutboxRecord candidate : ordered(candidates)) {
            String aggregateId = candidate.aggregateId();
            if (stalled.contains(aggregateId)) {
                continue;
            }

            long next = expected.computeIfAbsent(aggregateId, this::nextExpectedSequence);
            if (candidate.aggregateSequence() > next) {
                // Trou VERS L'AVANT : la ligne manquante n'a pas encore commite, ou elle a
                // echoue. Publier celle-ci maintenant casserait l'ordre de l'agregat, et
                // l'ordre des offsets Kafka ne se corrige pas apres coup. Situation normale,
                // donc DEBUG : elle se resout d'elle-meme au commit de la ligne manquante.
                log.debug("agregat {} en attente : sequence {} attendue, {} disponible",
                        aggregateId, next, candidate.aggregateSequence());
                stalled.add(aggregateId);
                continue;
            }
            if (candidate.aggregateSequence() < next) {
                // Trou VERS L'ARRIERE, et il ne se resout JAMAIS. Les sequences ne reculent pas,
                // et l'index unique (aggregate_id, aggregate_sequence) interdit de reecrire celle
                // qui manque : cette ligne ne deviendra publiable par aucune ecriture future.
                //
                // WHY la quarantaine plutot qu'un log : l'agregat est deja bloque pour toujours,
                // donc la quarantaine ne retire rien — elle rend le blocage VISIBLE, par ce que
                // l'indicateur de sante et l'alerte EdaOutboxStuck regardent deja. Mesure du
                // 2026-12-31 : en log.debug, 1 843 lignes sont restees figees une journee entiere
                // sans un mot, et le seul symptome etait une saga qui n'avancait plus.
                //
                // Le cas naissait de ceci : la sequence venait de max(outbox.aggregate_sequence)
                // et la marque de progres vit dans une AUTRE table, donc toute perte de lignes
                // publiees faisait redemarrer le compteur SOUS la marque. Corrige dans
                // JdbcOutboxRepository, mais une base deja abimee garde ses lignes.
                log.error("agregat {} definitivement bloque : sequence {} attendue, {} disponible "
                                + "— la sequence a redemarre sous la marque de progres, la ligne "
                                + "{} est mise en quarantaine",
                        aggregateId, next, candidate.aggregateSequence(), candidate.id());
                quarantine.sequenceFellBehind(candidate, next);
                stalled.add(aggregateId);
                continue;
            }

            try {
                rowPublisher.publishOne(candidate);
                expected.put(aggregateId, next + 1);
            } catch (RuntimeException e) {
                // WHY l'echec est enregistre ICI et non dans OutboxRowPublisher : la
                // transaction de publication vient d'etre annulee. Toute ecriture faite DANS
                // cette transaction le serait aussi — attempts n'augmenterait jamais et la
                // ligne reboucherait pour toujours sans atteindre maxAttempts. A ce point,
                // aucune transaction n'est active, donc le REQUIRES_NEW de la quarantaine
                // ouvre bien la sienne.
                quarantine.recordFailure(candidate, e);

                // Puis une seule chose : arreter CET agregat, et continuer les autres.
                log.warn("agregat {} arrete sur la sequence {} : {}",
                        aggregateId, candidate.aggregateSequence(), e.toString());
                stalled.add(aggregateId);
            }
        }
    }

    /** Séquence attendue : la suivante de la dernière publiée, ou 1 si rien ne l'a jamais été. */
    private long nextExpectedSequence(String aggregateId) {
        OptionalLong lastPublished = repository.lastPublishedSequence(aggregateId);
        // WHY `1` et non `0` quand c'est vide : les sequences commencent a 1. Attendre 0 ferait
        // attendre une ligne qui n'existera jamais, et bloquerait tout agregat neuf.
        return lastPublished.isPresent() ? lastPublished.getAsLong() + 1 : 1L;
    }

    /**
     * Trie par agrégat puis par séquence.
     *
     * <p>WHY ne pas se fier à l'ordre du {@code select} : la requête trie déjà ainsi, mais la
     * garantie d'ordre de toute la phase ne doit pas dépendre d'un {@code order by} qu'un
     * futur changement de requête pourrait perdre en silence. Le tri est ici, à côté du test
     * qui le vérifie.
     */
    private static List<OutboxRecord> ordered(List<OutboxRecord> candidates) {
        List<OutboxRecord> sorted = new ArrayList<>(candidates);
        sorted.sort(java.util.Comparator
                .comparing(OutboxRecord::aggregateId)
                .thenComparingLong(OutboxRecord::aggregateSequence));
        return sorted;
    }
}
