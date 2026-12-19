package com.formation.eda.payment.application;

import com.formation.eda.events.order.OrderPlaced;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * L'effet de payment-service a la reception d'un {@code OrderPlaced}, en un seul endroit.
 *
 * <p>WHY un handler separe des listeners : les <b>trois</b> listeners — topic principal,
 * {@code .retry-1}, {@code .retry-2} — doivent produire exactement le meme effet. Dupliquer le
 * traitement dans chacun serait la facon la plus sure de les faire diverger, et une divergence
 * entre un etage de retry et le topic principal ne se verrait qu'en panne, c'est-a-dire au pire
 * moment. Meme decision que dans notification-service (P4-T5), et P6-T1 a confirme qu'il n'y a
 * pas d'abstraction a factoriser : quatre lignes par service, contre un handler generique dont la
 * bonne forme ne sera connue qu'avec les cinq participants ecrits.
 */
@Component
public class OrderPaymentHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderPaymentHandler.class);

    private final AuthorizePaymentService authorizePayment;

    public OrderPaymentHandler(AuthorizePaymentService authorizePayment) {
        this.authorizePayment = authorizePayment;
    }

    public void handle(ConsumerRecord<String, OrderPlaced> record) {
        OrderPlaced event = record.value();

        // Valeur nulle : echec de deserialisation passe par ErrorHandlingDeserializer, ou
        // tombstone. Sans ce garde-fou c'est une NPE, donc un trajet complet par les etages de
        // retry pour un message qui ne contient rien d'exploitable.
        if (event == null) {
            log.warn("ignore un message sans payload exploitable : cle={} topic={} partition={} offset={}",
                    record.key(), record.topic(), record.partition(), record.offset());
            return;
        }

        AuthorizePaymentService.Outcome outcome = authorizePayment.authorize(event);

        log.info("{} commande={} depuis {} partition={} offset={}",
                outcome, event.orderId(), record.topic(), record.partition(), record.offset());
    }
}
