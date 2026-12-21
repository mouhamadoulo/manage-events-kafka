package com.formation.eda.shipping.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.reliability.DomainEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * L'effet de shipping-service a la reception d'un evenement, en un seul endroit.
 *
 * <p>Aiguillage sur le type Java, que {@code EventTypeRoutingDeserializer} a su construire a partir
 * de l'{@code eventType} : ce service lit deux topics portant quatre types.
 */
@Component
public class ShippingEventHandler implements DomainEventHandler {

    private static final Logger log = LoggerFactory.getLogger(ShippingEventHandler.class);

    private final RememberOrderScopeService rememberOrderScope;
    private final CreateShipmentService createShipment;

    public ShippingEventHandler(RememberOrderScopeService rememberOrderScope,
                                CreateShipmentService createShipment) {
        this.rememberOrderScope = rememberOrderScope;
        this.createShipment = createShipment;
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
            case OrderPlaced order -> rememberOrderScope.remember(order);
            case StockReserved reserved -> {
                CreateShipmentService.Outcome outcome = createShipment.onStockReserved(reserved);
                log.info("{} commande={} article={} depuis {} partition={} offset={}",
                        outcome, reserved.orderId(), reserved.sku(), record.topic(),
                        record.partition(), record.offset());
            }
            // WHY une rupture de stock ne fait RIEN ici, et sort normalement : aucun colis n'a ete
            // cree, il n'y a donc rien a defaire. L'annulation de la commande est le travail
            // d'order-service (P6-T5), et c'est OrderCancelled qui declenchera les compensations
            // (ADR-004). Ce service n'a aucune ressource engagee a liberer, jamais.
            case StockUnavailable unavailable -> log.info(
                    "commande {} en rupture sur {} : aucun colis engage, rien a faire",
                    unavailable.orderId(), unavailable.sku());
            default -> {
                // Un type connu du registre mais inattendu sur ces topics. Ne pas lever : la
                // phase 6 ajoutera OrderCancelled et OrderCompleted a shop.order.events.v1, que ce
                // service ne traitera pas tous.
                log.info("type {} non traite par ce service, ignore : topic={} offset={}",
                        event.envelope().eventType(), record.topic(), record.offset());
            }
        }
    }
}
