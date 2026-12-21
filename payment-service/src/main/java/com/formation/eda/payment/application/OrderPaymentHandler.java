package com.formation.eda.payment.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.reliability.DomainEventHandler;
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
 *
 * <p><b>P6-T6 : ce topic porte desormais TROIS types</b>, et c'est ici que l'aiguillage se fait, sur
 * le type Java que {@code EventTypeRoutingDeserializer} a construit depuis l'en-tete
 * {@code eventType}. La propriete {@code json.value.type} qui le precedait n'en designait qu'un :
 * depuis que P6-T5 publie {@code OrderCompleted} sur {@code shop.order.events.v1}, ce service
 * envoyait en DLT un evenement parfaitement valide <b>en le faisant passer pour une panne</b> — le
 * symptome le plus trompeur de ce projet, et il etait deja ecrit dans CLAUDE.md §5.
 */
@Component
public class OrderPaymentHandler implements DomainEventHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderPaymentHandler.class);

    private final AuthorizePaymentService authorizePayment;
    private final RefundPaymentService refundPayment;

    public OrderPaymentHandler(AuthorizePaymentService authorizePayment,
                               RefundPaymentService refundPayment) {
        this.authorizePayment = authorizePayment;
        this.refundPayment = refundPayment;
    }

    @Override
    public void handle(ConsumerRecord<String, DomainEvent> record) {
        DomainEvent event = record.value();

        // Valeur nulle : echec de deserialisation passe par ErrorHandlingDeserializer, ou
        // tombstone. Sans ce garde-fou c'est une NPE, donc un trajet complet par les etages de
        // retry pour un message qui ne contient rien d'exploitable.
        if (event == null) {
            log.warn("ignore un message sans payload exploitable : cle={} topic={} partition={} offset={}",
                    record.key(), record.topic(), record.partition(), record.offset());
            return;
        }

        switch (event) {
            case OrderPlaced placed -> log.info("{} commande={} depuis {} partition={} offset={}",
                    authorizePayment.authorize(placed), placed.orderId(),
                    record.topic(), record.partition(), record.offset());

            // La compensation. Ce service decide SEUL de ce qu'il a a defaire : l'evenement ne
            // porte ni montant ni reference d'autorisation, c'est la base qui les a.
            case OrderCancelled cancelled -> log.info(
                    "{} commande={} motif={} depuis {} partition={} offset={}",
                    refundPayment.refund(cancelled), cancelled.orderId(), cancelled.reason(),
                    record.topic(), record.partition(), record.offset());

            default -> {
                // OrderCompleted aujourd'hui : il n'y a rien a faire d'une commande achevee quand
                // on est le domaine du paiement, et la sortie normale est donc correcte — le
                // travail de ce record est fait. Mais la ligne n'est pas facultative : sans elle,
                // un type qu'on CROIT ignorer et qu'on aurait du traiter disparait sans trace.
                log.info("type {} non traite par ce service, ignore : topic={} offset={}",
                        event.envelope().eventType(), record.topic(), record.offset());
            }
        }
    }
}
