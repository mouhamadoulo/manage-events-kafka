package com.formation.eda.inventory.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.kafka.reliability.DomainEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * L'effet d'inventory-service a la reception d'un evenement, en un seul endroit.
 *
 * <p>Ce service consomme <b>deux topics</b> portant <b>plusieurs types</b>
 * d'evenements. L'aiguillage se fait ici, sur le type Java — que
 * {@code EventTypeRoutingDeserializer} a su construire a partir de l'{@code eventType}, puisque
 * {@code json.value.type} ne designe qu'une classe.
 *
 * <p>Comme ailleurs, les listeners du topic principal et des etages de retry appellent ce <b>meme</b>
 * handler : un etage de retry n'est pas un traitement degrade, c'est le meme traitement plus tard.
 */
@Component
public class InventoryEventHandler implements DomainEventHandler {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventHandler.class);

    private final RememberOrderLinesService rememberOrderLines;
    private final ReserveStockService reserveStock;
    private final ReleaseStockService releaseStock;

    public InventoryEventHandler(RememberOrderLinesService rememberOrderLines,
                                 ReserveStockService reserveStock,
                                 ReleaseStockService releaseStock) {
        this.rememberOrderLines = rememberOrderLines;
        this.reserveStock = reserveStock;
        this.releaseStock = releaseStock;
    }

    @Override
    public void handle(ConsumerRecord<String, DomainEvent> record) {
        DomainEvent event = record.value();

        // Valeur nulle : echec de deserialisation passe par ErrorHandlingDeserializer, ou
        // tombstone. Sans ce garde-fou, c'est une NPE — donc un trajet complet par les etages de
        // retry pour un message qui ne contient rien d'exploitable.
        if (event == null) {
            log.warn("ignore un message sans payload exploitable : cle={} topic={} partition={} offset={}",
                    record.key(), record.topic(), record.partition(), record.offset());
            return;
        }

        switch (event) {
            case OrderPlaced order -> rememberOrderLines.remember(order);
            case PaymentAuthorized payment -> {
                ReserveStockService.Outcome outcome = reserveStock.reserve(payment);
                log.info("{} commande={} depuis {} partition={} offset={}",
                        outcome, payment.orderId(), record.topic(),
                        record.partition(), record.offset());
            }
            // WHY un refus de paiement n'a RIEN a faire ici, et sort normalement : aucune ressource
            // n'a ete engagee par ce service, il n'y a donc rien a liberer (§5.1). La marque
            // d'idempotence posee avant le traitement reste en place, et c'est correct : au
            // passage suivant, il n'y aura toujours rien a faire. Le piege de CLAUDE.md §5 vise
            // une sortie normale qui laisse du TRAVAIL non fait ; ici il n'y en a aucun, jamais.
            //
            // WHY ne pas filtrer ce type a la source : le filtrer ferait croire, a la lecture du
            // listener, que ce topic ne porte qu'un type. Le voir arriver et decider de ne rien
            // faire est la verite du systeme.
            case PaymentDeclined declined -> log.info(
                    "paiement refuse commande={} motif={} : aucun stock n'a ete engage, rien a faire",
                    declined.orderId(), declined.reason());
            // La compensation (§5.3). Ce service decide SEUL de ce qu'il a a defaire :
            // l'evenement ne porte ni article ni quantite, c'est la base qui les a.
            case OrderCancelled cancelled -> log.info(
                    "{} commande={} motif={} depuis {} partition={} offset={}",
                    releaseStock.release(cancelled), cancelled.orderId(), cancelled.reason(),
                    record.topic(), record.partition(), record.offset());
            default -> {
                // Un type connu du registre mais inattendu sur ces topics. Ne pas lever :
                // OrderCompleted arrive ici et n'a rien a dire au stock.
                log.info("type {} non traite par ce service, ignore : topic={} offset={}",
                        event.envelope().eventType(), record.topic(), record.offset());
            }
        }
    }
}
