package com.formation.eda.shipping.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.Shipment;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.Set;
import java.util.TreeSet;

/**
 * Cas d'usage « creer l'expedition d'une commande entierement reservee ».
 *
 * <p><b>Le premier traitement de la saga qui naisse d'un COMPTAGE.</b> Tous les precedents
 * reagissaient a un fait unique : une commande passee, un paiement autorise. Ici, une commande de 3
 * articles produit 3 {@code StockReserved} sur jusqu'a 3 partitions differentes, dans un ordre
 * quelconque, et chacun peut etre relivre. L'expedition ne doit naitre qu'une fois, au dernier.
 *
 * <p><b>Compter des {@code sku} distincts, jamais incrementer.</b> Un compteur atteindrait 3 avec
 * deux articles sur trois des qu'un evenement est rejoue — ce que la livraison « au moins une
 * fois » de Kafka garantit, sans parler d'un rejeu manuel depuis la DLT. C'est le piege §6.2 de la
 * carte de saga, et c'est le seul endroit du projet ou il mord.
 *
 * <p>Comme ailleurs, la note de reservation, la decision d'expedier et l'evenement qui l'annonce
 * sont ecrits dans <b>une seule</b> transaction : un colis sans son evenement serait un colis que
 * personne n'attend, et la saga n'a pas d'orchestrateur pour s'en apercevoir.
 */
public class CreateShipmentService {

    /** Ce qui s'est reellement passe. Rendu au listener, qui le journalise. */
    public enum Outcome {
        /** Le dernier article manquant vient d'arriver : expedition creee, evenement publie. */
        CREATED,
        /**
         * L'article est note, mais la commande n'est pas complete : rien d'autre n'a eu lieu.
         *
         * <p>Cas <b>normal</b>, et majoritaire : sur une commande de 3 lignes, 2 passages sur 3
         * finissent ainsi.
         */
        WAITING,
        /**
         * Cette commande a deja un colis : rien n'a ete publie.
         *
         * <p>Cas normal au deuxieme passage du <b>dernier</b> {@code StockReserved}.
         */
        ALREADY_SHIPPED
    }

    private static final Logger log = LoggerFactory.getLogger(CreateShipmentService.class);

    private final OrderScopeProjection orders;
    private final ReservationLedger reservations;
    private final ShipmentRegistry shipments;
    private final OutboxWriter outbox;
    private final Clock clock;

    public CreateShipmentService(OrderScopeProjection orders,
                                 ReservationLedger reservations,
                                 ShipmentRegistry shipments,
                                 OutboxWriter outbox,
                                 Clock clock) {
        this.orders = orders;
        this.reservations = reservations;
        this.shipments = shipments;
        this.outbox = outbox;
        this.clock = clock;
    }

    @Transactional
    public Outcome onStockReserved(StockReserved reserved) {
        String orderId = reserved.orderId();

        Set<String> expected = orders.expectedSkus(orderId);
        if (expected.isEmpty()) {
            // L'OrderPlaced de cette commande n'est pas encore arrive : sans la liste des articles
            // attendus, « complete » n'a aucun sens — et conclure a une commande d'un seul article
            // expedierait un colis incomplet.
            //
            // WHY lever plutot qu'ignorer : la marque d'idempotence est posee AVANT le traitement
            // (phase 4). Sortir normalement laisserait cette marque en place, et l'article ne
            // serait jamais compte. L'exception transitoire envoie le record en .retry-1 : son
            // attente devient un topic, visible et rejouable (ADR-005).
            throw new TransientProcessingException(
                    "commande " + orderId + " inconnue : OrderPlaced n'est pas arrive, on reessaiera");
        }

        boolean fresh = reservations.record(orderId, reserved.sku(), reserved.quantity());
        Set<String> served = new TreeSet<>(reservations.reservedSkus(orderId));

        if (!served.containsAll(expected)) {
            Set<String> missing = new TreeSet<>(expected);
            missing.removeAll(served);
            log.info("commande {} incomplete : {}/{} articles reserves, manque {}",
                    orderId, served.size(), expected.size(), missing);
            // Sortie NORMALE, et c'est correct : le travail de ce record etait de noter son
            // article, et il est note. Le piege de CLAUDE.md §5 vise une sortie normale qui laisse
            // du travail NON fait ; ici il n'en reste aucun pour cet evenement.
            return Outcome.WAITING;
        }

        Shipment shipment = Shipment.of(orderId, clock.instant());
        if (!shipments.claim(shipment)) {
            // Le dernier StockReserved est passe deux fois. L'article etait deja note (fresh ==
            // false), la commande etait deja complete, et le colis existe : il n'y a rien a faire.
            log.info("commande {} deja expediee ({}), aucun evenement publie",
                    orderId, Shipment.shipmentIdFor(orderId));
            return Outcome.ALREADY_SHIPPED;
        }

        outbox.write(Topics.SHIPPING_EVENTS, ShipmentCreated.causedBy(
                reserved.envelope(),
                orderId,
                shipment.shipmentId(),
                shipment.carrier(),
                shipment.trackingNumber()));

        log.info("commande {} complete au {}e article ({}) : expedition {} creee, suivi {}",
                orderId, served.size(), fresh ? "nouveau" : "deja connu",
                shipment.shipmentId(), shipment.trackingNumber());
        return Outcome.CREATED;
    }
}
