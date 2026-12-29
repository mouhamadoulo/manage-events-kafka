package com.formation.eda.inventory.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.events.order.OrderCancelled;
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
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

/**
 * Cas d'usage « rendre au stock ce qu'une commande annulee avait pris » (§5.3).
 *
 * <p><b>Une compensation, pas un rollback.</b> La reservation a existe, et d'autres commandes ont
 * pu etre refusees pendant qu'elle tenait l'article. La ligne de {@code reservation} passe donc a
 * {@code RELEASED} : elle n'est pas effacee, parce que l'histoire de ce qui a ete engage doit
 * rester lisible.
 *
 * <p><b>Ce service ne decide pas s'il doit compenser</b> : il regarde ce qu'il a lui-meme engage.
 * {@code OrderCancelled} ne porte ni article ni quantite — c'est le domaine du stock qui les
 * possede, et c'est exactement ce qui distingue une choregraphie d'un orchestrateur, lequel
 * devrait tenir a jour une copie de l'etat de chaque participant pour savoir quoi lui demander.
 */
public class ReleaseStockService {

    /** Ce qui s'est reellement passe. Rendu au handler, qui le journalise. */
    public enum Outcome {
        /** Le stock a ete rendu, un {@code StockReleased} par article. */
        RELEASED,
        /**
         * La reservation avait ete refusee pour rupture : rien n'avait ete pose (tout ou rien),
         * donc rien a rendre. C'est le chemin de §5.2, et c'est le plus frequent.
         */
        NOTHING_TO_RELEASE,
        /** Le stock avait deja ete rendu : relivraison de l'{@code OrderCancelled}. */
        ALREADY_RELEASED,
        /**
         * Aucune decision de stock n'avait ete prise : l'annulation a devance le
         * {@code PaymentAuthorized} (§6.4). La memoire est posee, et c'est elle qui fera refuser
         * la reservation quand elle arrivera.
         */
        CANCELLATION_REMEMBERED
    }

    private static final Logger log = LoggerFactory.getLogger(ReleaseStockService.class);

    private final OrderLinesProjection lines;
    private final InventoryLedger ledger;
    private final OutboxWriter outbox;
    private final Clock clock;

    public ReleaseStockService(OrderLinesProjection lines,
                               InventoryLedger ledger,
                               OutboxWriter outbox,
                               Clock clock) {
        this.lines = lines;
        this.ledger = ledger;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Transactional
    public Outcome release(OrderCancelled cancelled) {
        String orderId = cancelled.orderId();
        Optional<Reservation> existing = ledger.find(orderId);

        if (existing.isEmpty()) {
            return remember(cancelled, orderId);
        }

        Reservation reservation = existing.get();
        if (reservation.isCancelled()) {
            log.info("commande {} deja connue comme annulee par le stock, rien a faire", orderId);
            return Outcome.CANCELLATION_REMEMBERED;
        }
        if (!reservation.isReserved()) {
            // UNAVAILABLE : la reservation est tout ou rien, donc une rupture n'a RIEN pose.
            // RELEASED : une livraison precedente a deja rendu le stock.
            // Dans les deux cas il n'y a aucun travail en attente, et la sortie normale est
            // correcte — le piege de CLAUDE.md §5 vise une sortie qui laisse du travail non fait.
            log.info("commande {} en {} : rien a liberer", orderId, reservation.status());
            return reservation.status().equals(Reservation.RELEASED)
                    ? Outcome.ALREADY_RELEASED
                    : Outcome.NOTHING_TO_RELEASE;
        }

        List<OrderLineSnapshot> orderLines = lines.linesOf(orderId);
        if (orderLines.isEmpty()) {
            // Ne peut pas arriver : une reservation RESERVED a ete posee a partir de ces memes
            // lignes. Si elles ont disparu, le stock est deja faux et deviner la quantite a
            // rendre l'empirerait.
            throw new IllegalStateException("commande " + orderId + " reservee mais sans aucune"
                    + " ligne connue : impossible de savoir quoi rendre");
        }

        // Le meme tri que la reservation, et pour la meme raison : c'est la seule chose qui rend
        // l'interblocage impossible entre deux transactions touchant les memes articles. Une
        // annulation et une reservation concurrentes sur {A, B} se croiseraient sans lui.
        List<String> skus = orderLines.stream()
                .map(OrderLineSnapshot::sku)
                .distinct()
                .sorted()
                .toList();
        ledger.lockAvailable(skus);

        if (!ledger.markReleased(orderId)) {
            // Une autre livraison a libere entre la lecture et ici. Ne PAS rendre le stock une
            // seconde fois : l'article apparaitrait en double dans l'inventaire.
            log.info("commande {} liberee par une autre livraison, rien a faire", orderId);
            return Outcome.ALREADY_RELEASED;
        }

        for (OrderLineSnapshot line : ordered(orderLines)) {
            StockState state = ledger.release(line.sku(), line.quantity());
            // Meme transaction que le mouvement de stock : un stock rendu dont l'evenement
            // manquerait serait une compensation que personne ne pourrait constater.
            outbox.write(Topics.INVENTORY_EVENTS, StockReleased.causedBy(
                    cancelled.envelope(), orderId, line.sku(), line.quantity()));
            // Et l'ETAT d'apres, sur le topic compacte (P9-T10). Une liberation est le cas ou la
            // difference se voit le mieux : le delta seul ne vaut que si l'on a vu la reservation
            // qu'il annule, et sept jours de retention ne le garantissent pas — la position de
            // P9-T3 passe sous zero exactement la.
            outbox.write(Topics.INVENTORY_STATE, StockStateChanged.causedBy(
                    cancelled.envelope(), state.sku(), state.available(), state.reserved()));
        }

        // WARN et non INFO : rendre du stock est un mouvement d'inventaire. Il est normal, mais
        // il doit se voir dans la trace sans avoir a la filtrer.
        log.warn("commande {} annulee ({}) : {} ligne(s) rendues au stock",
                orderId, cancelled.reason(), orderLines.size());
        return Outcome.RELEASED;
    }

    /**
     * L'annulation a devance le {@code PaymentAuthorized} (§6.4).
     *
     * <p>Les deux evenements viennent de topics differents : il n'existe aucune garantie d'ordre
     * entre eux, et une commande qui expire pendant que son paiement traine dans un etage de
     * retry produit exactement cette sequence. Ignorer l'annulation reserverait ensuite du stock
     * pour une commande morte, que plus aucun evenement ne viendrait liberer.
     */
    private Outcome remember(OrderCancelled cancelled, String orderId) {
        if (!ledger.rememberCancellation(orderId, clock.instant())) {
            // Une decision de stock est tombee entre la lecture et l'ecriture — la fenetre que
            // cette conception rend etroite, pas inexistante. Le prochain passage la lira et
            // liberera s'il le faut. Lever est donc la bonne reponse : sortir normalement
            // perdrait l'evenement en silence, la marque d'idempotence etant deja posee.
            throw new TransientProcessingException(
                    "une decision de stock est arrivee pour la commande " + orderId
                            + " pendant la prise en compte de son annulation : on reessaiera");
        }

        log.warn("commande {} annulee ({}) avant toute decision de stock : memorisee,"
                        + " la reservation qui arriverait sera refusee",
                orderId, cancelled.reason());
        return Outcome.CANCELLATION_REMEMBERED;
    }

    private static List<OrderLineSnapshot> ordered(List<OrderLineSnapshot> orderLines) {
        return orderLines.stream()
                .sorted(Comparator.comparing(OrderLineSnapshot::sku))
                .toList();
    }
}
