package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.payment.PaymentRefunded;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.reliability.DomainEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * L'effet d'une reponse de la saga sur l'agregat {@code Order}, en un seul endroit.
 *
 * <p>Aiguillage sur le type Java, que {@code EventTypeRoutingDeserializer} a su construire a partir
 * de l'en-tete {@code eventType} : ce service lit <b>trois</b> topics portant sept types, et
 * {@code json.value.type} n'en designerait qu'un.
 */
@Component
public class SagaEventHandler implements DomainEventHandler {

    private static final Logger log = LoggerFactory.getLogger(SagaEventHandler.class);

    private final AdvanceOrderService advanceOrder;

    public SagaEventHandler(AdvanceOrderService advanceOrder) {
        this.advanceOrder = advanceOrder;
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
            case PaymentAuthorized authorized -> log.info("{} commande={} depuis {} partition={} offset={}",
                    advanceOrder.onPaymentAuthorized(authorized), authorized.orderId(),
                    record.topic(), record.partition(), record.offset());
            case StockReserved reserved -> log.info("{} commande={} article={} depuis {} partition={} offset={}",
                    advanceOrder.onStockReserved(reserved), reserved.orderId(), reserved.sku(),
                    record.topic(), record.partition(), record.offset());
            case ShipmentCreated shipment -> log.info("{} commande={} expedition={} depuis {} partition={} offset={}",
                    advanceOrder.onShipmentCreated(shipment), shipment.orderId(),
                    shipment.shipmentId(), record.topic(), record.partition(), record.offset());

            // --- la branche d'echec (P6-T6) --------------------------------------------------
            case PaymentDeclined declined -> log.info("{} commande={} motif={} depuis {} partition={} offset={}",
                    advanceOrder.onPaymentDeclined(declined), declined.orderId(), declined.reason(),
                    record.topic(), record.partition(), record.offset());
            case StockUnavailable unavailable -> log.info("{} commande={} article={} depuis {} partition={} offset={}",
                    advanceOrder.onStockUnavailable(unavailable), unavailable.orderId(),
                    unavailable.sku(), record.topic(), record.partition(), record.offset());

            // --- la confirmation d'une compensation ------------------------------------------
            //
            // Rien a faire sur l'agregat, et c'est VOULU : il n'y a pas d'etat REFUNDING. Le
            // remboursement est un fait du domaine paiement, pas un etat de la commande — une
            // commande annulee reste annulee, remboursee ou non. Le suivre ici dupliquerait une
            // information dont payment-service est proprietaire, et deux representations du meme
            // fait divergent toujours (OrderStatus).
            //
            // Sortie normale, donc, et elle ne tombe pas dans le piege de CLAUDE.md §5 : la marque
            // d'idempotence reste posee sur un record dont le travail — se faire connaitre — est
            // fait. Mais la ligne, elle, n'est pas facultative : c'est la seule trace, cote
            // commande, qu'une compensation a bien eu lieu.
            case StockReleased released -> log.info(
                    "compensation confirmee : commande={} article={} quantite={} rendue"
                            + " depuis {} offset={}",
                    released.orderId(), released.sku(), released.quantity(),
                    record.topic(), record.offset());
            case PaymentRefunded refunded -> log.info(
                    "compensation confirmee : commande={} remboursement={} de {} {} (autorisation={})"
                            + " depuis {} offset={}",
                    refunded.orderId(), refunded.refundId(), refunded.amount(), refunded.currency(),
                    refunded.authorizationId(), record.topic(), record.offset());

            default -> {
                // Un type connu du registre mais inattendu sur ces topics. Ne pas lever : la
                // phase 8 fera consommer a ce service son propre topic, dont il voit deja passer
                // les types sur les etages de retry partages.
                log.info("type {} non traite par ce service, ignore : topic={} offset={}",
                        event.envelope().eventType(), record.topic(), record.offset());
            }
        }
    }
}
