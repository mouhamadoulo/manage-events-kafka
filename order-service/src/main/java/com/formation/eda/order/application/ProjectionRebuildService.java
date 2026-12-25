package com.formation.eda.order.application;

import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.domain.ProjectionOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;

/**
 * Purge la projection et la reconstruit depuis l'histoire (P8-T6).
 *
 * <p><b>POURQUOI PURGER, alors que reprojeter suffirait en apparence.</b> La garde monotone de
 * P8-T4 ({@code where order_summary.version < excluded.version}) est ce qui rend la projection
 * idempotente — et c'est exactement ce qui rend une <b>reparation sur place impossible</b>. Une
 * ligne fausse a la <i>bonne</i> version n'est jamais reecrite : reprojeter ne la corrige pas, et
 * ne signale rien. C'est le cas d'un bug de projecteur corrige depuis, ou d'une colonne ajoutee
 * apres coup. La purge n'est donc pas de la paresse, c'est le seul moyen de reparer ce que la
 * garde protege.
 *
 * <p><b>UNE SEULE TRANSACTION, et c'est un choix avec son revers.</b> Purge et reconstruction sont
 * dans la meme transaction : les lecteurs continuent de voir l'ancienne projection jusqu'au commit,
 * donc la reconstruction ne cree <b>aucune fenetre de 404</b>. Le revers est reel : c'est une
 * transaction longue, qui tient des verrous sur toutes les lignes reconstruites et qui est
 * tout-ou-rien. Decouper par agregat donnerait l'inverse — progression visible, et une fenetre
 * pendant laquelle le modele de lecture est vide. Pour une table dont chaque ligne est
 * reconstructible en quelques millisecondes, l'absence de fenetre vaut mieux que la progression.
 *
 * <p><b>Une histoire corrompue n'interrompt PAS la reconstruction.</b> L'agregat fautif est compte
 * et journalise, les autres sont reconstruits. L'inverse — tout annuler sur un seul agregat
 * illisible — ferait qu'une seule commande abimee empecherait a jamais de reparer les autres.
 * Consequence a assumer : cet agregat n'a plus de projection du tout, et c'est le rapport qui le
 * dit. Un echec silencieux serait pire.
 */
public class ProjectionRebuildService {

    private static final Logger log = LoggerFactory.getLogger(ProjectionRebuildService.class);

    /**
     * Borne dure du nombre d'agregats qu'un appel reconstruit.
     *
     * <p>Meme discipline que {@code DltReplayService.MAX_OFFSETS_PER_CALL} : un appel ne peut pas
     * faire tourner la memoire du service ni durer indefiniment. Au-dela, la reconstruction est
     * <b>refusee</b> — voir {@link #rebuildAll()}.
     */
    public static final int MAX_AGGREGATES_PER_REBUILD = 10_000;

    /** Nombre maximal d'identifiants fautifs listes dans le rapport. */
    private static final int MAX_REPORTED_FAILURES = 20;

    private final OrderEventStore events;
    private final OrderSummaryStore summaries;
    private final OrderProjector projector;

    public ProjectionRebuildService(OrderEventStore events,
                                    OrderSummaryStore summaries,
                                    OrderProjector projector) {
        this.events = events;
        this.summaries = summaries;
        this.projector = projector;
    }

    /**
     * Le resultat d'une reconstruction.
     *
     * @param aggregates  agregats trouves dans l'event store
     * @param projected   projections ecrites
     * @param failed      agregats dont l'histoire n'a pas pu etre repliee
     * @param failedIds   les premiers identifiants fautifs, pour pouvoir enqueter
     * @param purged      lignes de projection effacees avant la reconstruction
     * @param durationMs  duree de l'operation
     */
    public record RebuildReport(
            int aggregates,
            int projected,
            int failed,
            List<String> failedIds,
            int purged,
            long durationMs) {

        public RebuildReport {
            failedIds = List.copyOf(failedIds);
        }
    }

    /**
     * Purge la projection et la reconstruit entierement.
     *
     * @throws IllegalStateException si l'event store contient plus de
     *         {@value #MAX_AGGREGATES_PER_REBUILD} agregats. <b>Rien n'est purge dans ce cas</b> :
     *         une reconstruction bornee qui purge sans pouvoir tout restaurer transformerait son
     *         garde-fou en mecanisme de perte de donnees
     */
    @Transactional
    public RebuildReport rebuildAll() {
        long start = System.nanoTime();

        // Demander une unite de plus que la borne est ce qui permet de SAVOIR qu'on la depasse.
        // Sans cela, une liste de 10 000 identifiants est indiscernable d'un event store qui en
        // contient exactement 10 000 — et la reconstruction serait silencieusement partielle.
        List<String> ids = events.aggregateIds(MAX_AGGREGATES_PER_REBUILD + 1);
        if (ids.size() > MAX_AGGREGATES_PER_REBUILD) {
            throw new IllegalStateException(
                    ("l'event store contient plus de %d agregats : reconstruction refusee, "
                            + "la projection n'a pas ete touchee").formatted(MAX_AGGREGATES_PER_REBUILD));
        }

        // GARDE-FOU AJOUTE APRES REVUE : un event store vide face a une projection peuplee.
        //
        // La doctrine « la projection ne contient rien qui ne soit derive » rend la purge anodine —
        // SAUF tant que rien n'alimente l'event store. Aujourd'hui les commandes de la base de
        // developpement n'ont aucun evenement : purger leur projection la detruirait pour de bon,
        // puisque la reconstruction n'aurait rien a rejouer. Le cas est donc, en l'etat, le seul
        // chemin de PERTE DE DONNEES de ce service, et il se presentait comme un succes.
        //
        // Il disparaitra de lui-meme le jour ou la saga ecrira dans l'event store : une projection
        // peuplee aura alors toujours des evenements derriere elle.
        int existing = summaries.count();
        if (ids.isEmpty() && existing > 0) {
            throw new IllegalStateException(
                    ("l'event store est vide alors que la projection contient %d lignes : "
                            + "reconstruction refusee, elle les effacerait sans pouvoir les "
                            + "reconstruire. La projection n'a pas ete touchee.").formatted(existing));
        }

        int purged = summaries.clear();

        int projected = 0;
        List<String> failedIds = new ArrayList<>();
        int failed = 0;
        for (String aggregateId : ids) {
            try {
                if (projector.project(aggregateId) == ProjectionOutcome.PROJECTED) {
                    projected++;
                }
            } catch (CorruptedHistoryException e) {
                failed++;
                if (failedIds.size() < MAX_REPORTED_FAILURES) {
                    failedIds.add(aggregateId);
                }
                // ERROR et non WARN : personne ne reviendra reconstruire cet agregat tout seul, et
                // sa commande restera absente du modele de lecture jusqu'a intervention.
                log.error("reconstruction de projection : histoire illisible pour {} — "
                        + "cette commande n'a plus de projection", aggregateId, e);
            }
        }

        long durationMs = (System.nanoTime() - start) / 1_000_000;
        log.info("reconstruction de projection terminee : {} agregats, {} projetes, {} en echec, "
                + "{} lignes purgees, {} ms", ids.size(), projected, failed, purged, durationMs);
        return new RebuildReport(ids.size(), projected, failed, failedIds, purged, durationMs);
    }
}
