package com.formation.eda.inventory.application;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLineSnapshot;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.inventory.domain.Reservation;
import com.formation.eda.inventory.domain.StockState;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Cas d'usage « reserver le stock d'une commande payee ».
 *
 * <p><b>Tout ou rien par commande, faits par article.</b> Les deux tiennent ensemble parce qu'ils
 * vivent a des endroits differents : l'atomicite est dans la transaction Postgres, la granularite
 * est dans les evenements publies. Le stock d'un article ne sait rien des autres articles d'une
 * commande — c'est le domaine du stock qui parle dans les evenements.
 *
 * <p>Si une seule ligne manque, <b>aucune</b> n'est posee et un seul {@code StockUnavailable} est
 * publie. Il n'existe donc jamais de reservation partielle a liberer sur ce chemin, et c'est ce qui
 * rend la compensation de §5.2 aussi simple : seul le paiement est a rembourser.
 *
 * <p>Comme dans {@code payment-service}, la decision et les evenements qui l'annoncent sont ecrits
 * dans <b>une seule</b> transaction — l'etat sans l'evenement laisserait du stock reserve que
 * personne n'attend, et la saga n'a pas d'orchestrateur pour s'en apercevoir.
 */
public class ReserveStockService {

    /** Ce qui s'est reellement passe. Rendu au listener, qui le journalise. */
    public enum Outcome {
        /** Toutes les lignes reservees, un {@code StockReserved} par article. */
        RESERVED,
        /** Une ligne au moins manquait : rien n'a bouge, un {@code StockUnavailable} publie. */
        UNAVAILABLE,
        /**
         * Cette commande avait deja une decision : rien n'a ete ecrit, rien n'a ete publie.
         *
         * <p>Cas <b>normal</b> au deuxieme passage du meme evenement, que le retry etage de la
         * phase 4 garantit.
         */
        ALREADY_DECIDED
    }

    private static final Logger log = LoggerFactory.getLogger(ReserveStockService.class);

    private final OrderLinesProjection lines;
    private final InventoryLedger ledger;
    private final OutboxWriter outbox;
    private final Clock clock;

    public ReserveStockService(OrderLinesProjection lines,
                               InventoryLedger ledger,
                               OutboxWriter outbox,
                               Clock clock) {
        this.lines = lines;
        this.ledger = ledger;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Transactional
    public Outcome reserve(PaymentAuthorized payment) {
        String orderId = payment.orderId();

        List<OrderLineSnapshot> orderLines = lines.linesOf(orderId);
        if (orderLines.isEmpty()) {
            // L'OrderPlaced de cette commande n'est pas encore arrive. Les deux evenements
            // viennent de topics DIFFERENTS : il n'existe aucune garantie d'ordre entre eux
            // (docs/saga-commande.md §6.1), et ce n'est pas un cas rare — les deux chaines ont
            // chacune leur outbox, leur polling et leur latence.
            //
            // WHY une exception RETRYABLE et non un abandon : sortir normalement perdrait
            // l'evenement en silence, puisque la marque d'idempotence est deja posee ; le classer
            // non-retryable l'enverrait en DLT alors que rien n'est casse. Les etages .retry-1 et
            // .retry-2 sont exactement faits pour cela : attendre, puis reessayer. Si la commande
            // n'est toujours pas connue apres les deux etages, la DLT est alors le bon endroit —
            // ce n'est plus un desordre, c'est un evenement orphelin.
            throw new TransientProcessingException(
                    "lignes de la commande " + orderId + " pas encore connues : "
                            + "OrderPlaced n'est pas arrive, on reessaiera");
        }

        // Tri impose ici, une fois : c'est la seule chose qui rend l'interblocage impossible
        // entre deux commandes partageant des articles (cf. InventoryLedger#lockAvailable).
        List<String> skus = orderLines.stream()
                .map(OrderLineSnapshot::sku)
                .distinct()
                .sorted()
                .toList();

        Map<String, Integer> available = ledger.lockAvailable(skus);
        Instant decidedAt = clock.instant();

        OrderLineSnapshot missing = firstMissing(orderLines, available);

        if (missing != null) {
            int availableForMissing = available.getOrDefault(missing.sku(), 0);
            // La prise d'abord : elle decide qui publie. Si une autre livraison du meme evenement
            // a deja tranche, on ne publie pas un second fait.
            if (!ledger.claim(Reservation.unavailable(orderId, missing.sku(), decidedAt))) {
                return alreadyDecided(orderId);
            }

            outbox.write(Topics.INVENTORY_EVENTS, StockUnavailable.causedBy(
                    payment.envelope(), orderId, missing.sku(),
                    missing.quantity(), availableForMissing));

            // WARN et non ERROR : une rupture de stock est un resultat metier normal. En ERROR,
            // l'exploitation apprendrait a ignorer les ERROR.
            log.warn("stock insuffisant commande={} article={} demande={} disponible={}, "
                            + "AUCUNE ligne reservee",
                    orderId, missing.sku(), missing.quantity(), availableForMissing);
            return Outcome.UNAVAILABLE;
        }

        if (!ledger.claim(Reservation.reserved(orderId, decidedAt))) {
            return alreadyDecided(orderId);
        }

        // Toutes les lignes, ou aucune : a ce point la decision est prise et le verrou tenu.
        for (OrderLineSnapshot line : ordered(orderLines)) {
            StockState state = ledger.reserve(line.sku(), line.quantity());
            outbox.write(Topics.INVENTORY_EVENTS, StockReserved.causedBy(
                    payment.envelope(), orderId, line.sku(), line.quantity()));
            // Le DELTA ci-dessus et l'ETAT ci-dessous, pour le meme mouvement et dans la meme
            // transaction. Ce ne sont pas deux ecritures du meme fait : « 3 ont ete reserves » ne
            // se lit qu'en ayant tous les records qui precedent, « il en reste 3 » se suffit. Les
            // deux topics different donc jusque dans leur politique de nettoyage — duree d'un
            // cote, compaction de l'autre (P9-T10).
            publishState(payment.envelope(), state);
        }

        log.info("stock reserve commande={} lignes={}", orderId, orderLines.size());
        return Outcome.RESERVED;
    }

    /**
     * Publie l'etat de l'article apres le mouvement, sur le topic compacte.
     *
     * <p><b>Rien n'est publie sur le chemin de la rupture</b>, et c'est volontaire : un
     * {@code StockUnavailable} ne modifie aucun stock (la reservation est tout ou rien), donc il
     * n'y a pas de nouvel etat a annoncer. Republier l'etat inchange mettrait sur un topic
     * compacte un record qui n'apprend rien, et ferait croire a un mouvement.
     */
    private void publishState(EventEnvelope cause, StockState state) {
        outbox.write(Topics.INVENTORY_STATE, StockStateChanged.causedBy(
                cause, state.sku(), state.available(), state.reserved()));
    }

    private Outcome alreadyDecided(String orderId) {
        log.info("commande {} deja decidee par le stock, rien a faire", orderId);
        return Outcome.ALREADY_DECIDED;
    }

    /**
     * @return la premiere ligne que le stock ne peut pas servir, dans l'ordre des skus, ou
     *         {@code null} si toutes peuvent l'etre.
     *
     * <p>WHY « dans l'ordre des skus » et non dans l'ordre de la commande : la ligne retenue finit
     * dans l'evenement publie, donc deux livraisons du meme evenement doivent designer <b>la
     * meme</b> ligne fautive. Un ordre dependant du panier le ferait varier avec la projection.
     */
    private static OrderLineSnapshot firstMissing(List<OrderLineSnapshot> orderLines,
                                                  Map<String, Integer> available) {
        return ordered(orderLines).stream()
                .filter(line -> available.getOrDefault(line.sku(), 0) < line.quantity())
                .findFirst()
                .orElse(null);
    }

    private static List<OrderLineSnapshot> ordered(List<OrderLineSnapshot> orderLines) {
        List<OrderLineSnapshot> sorted = new ArrayList<>(orderLines);
        sorted.sort(Comparator.comparing(OrderLineSnapshot::sku));
        return sorted;
    }
}
