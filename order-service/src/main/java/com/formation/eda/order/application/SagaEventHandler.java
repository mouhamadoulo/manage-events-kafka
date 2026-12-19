package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.reliability.NonRetryableEventException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * L'effet d'une reponse de la saga sur l'agregat {@code Order}, en un seul endroit.
 *
 * <p>Aiguillage sur le type Java, que {@code EventTypeRoutingDeserializer} a su construire a partir
 * de l'en-tete {@code eventType} : ce service lit <b>trois</b> topics portant quatre types, et
 * {@code json.value.type} n'en designerait qu'un.
 */
@Component
public class SagaEventHandler {

    private static final Logger log = LoggerFactory.getLogger(SagaEventHandler.class);

    private final AdvanceOrderService advanceOrder;

    public SagaEventHandler(AdvanceOrderService advanceOrder) {
        this.advanceOrder = advanceOrder;
    }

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

            // --- la branche d'echec, qui est le travail de P6-T6 -----------------------------
            //
            // WHY LEVER plutot que journaliser et sortir : la marque d'idempotence est posee avant
            // le traitement. Sortir normalement marquerait ces evenements comme traites, et quand
            // P6-T6 saura les annuler, ils ne reviendraient JAMAIS — la commande resterait bloquee
            // en PENDING_PAYMENT pour toujours, et seul le timeout de P6-T7 finirait par la
            // ramasser, sans jamais dire pourquoi. En DLT, l'evenement est visible et rejouable
            // (POST /admin/dlt/replay) des que la branche existe.
            case PaymentDeclined declined -> throw notYetImplemented(
                    "PaymentDeclined", declined.orderId(), declined.reason());
            case StockUnavailable unavailable -> throw notYetImplemented(
                    "StockUnavailable", unavailable.orderId(), unavailable.sku());

            default -> {
                // Un type connu du registre mais inattendu sur ces topics. Ne pas lever : la
                // phase 6 ajoutera PaymentRefunded et StockReleased, que ce service ne traitera pas
                // tous, et la phase 8 fera consommer a ce service son propre topic.
                log.info("type {} non traite par ce service, ignore : topic={} offset={}",
                        event.envelope().eventType(), record.topic(), record.offset());
            }
        }
    }

    private static NonRetryableEventException notYetImplemented(String eventType, String orderId,
                                                                String detail) {
        return new NonRetryableEventException(
                eventType + " recu pour la commande " + orderId + " (" + detail + ") : la branche"
                        + " d'annulation est P6-T6. Conserve en DLT, rejouable — ne pas marquer"
                        + " traite un evenement qu'on ne sait pas encore traiter");
    }
}
