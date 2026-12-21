package com.formation.eda.inventory.infrastructure.kafka;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.Topics;
import com.formation.eda.inventory.application.InventoryEventHandler;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les six listeners d'inventory-service : deux topics, trois etages chacun.
 *
 * <p>C'est le premier service de la saga a consommer <b>deux</b> topics metier, et le nombre de
 * methodes le montre : 2 topics × (principal + 2 etages de retry). Ces six declarations restent
 * ecrites a la main : l'attribut {@code topics} de {@code @KafkaListener} exige des constantes de
 * compilation, donc ni boucle ni liste calculee. Ce qui a ete factorise en P6-T9, ce sont les deux
 * choses qui se redisaient sans etre verifiees : le corps des etages
 * ({@link RetryStageSupport#processRetryRecord}) et le cablage
 * ({@code RetryStageWiringValidator}).
 *
 * <p>WHY ecouter aussi {@code shop.order.events.v1} alors que la reservation se declenche sur le
 * paiement : ce service a besoin des <b>lignes</b> de la commande, que {@code PaymentAuthorized} ne
 * porte pas — et ne doit pas porter. Il s'en fait donc une projection locale (cf.
 * {@code OrderLinesProjection}).
 *
 * <p>WHY les deux topics ont leurs propres etages de retry : un service qui publie en
 * {@code .retry-1} sans l'ecouter laisse ses echecs dans un topic que personne ne relit. Et c'est
 * precisement par cet etage que passe le desordre entre topics — un {@code PaymentAuthorized}
 * arrive avant son {@code OrderPlaced} y attend, puis reessaie.
 */
@Component
public class InventoryListeners {

    private final InventoryEventHandler handler;
    private final RetryStageSupport retryStageSupport;

    public InventoryListeners(InventoryEventHandler handler, RetryStageSupport retryStageSupport) {
        this.handler = handler;
        this.retryStageSupport = retryStageSupport;
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onOrderEvent(ConsumerRecord<String, DomainEvent> record) {
        handler.handle(record);
    }

    @KafkaListener(
            topics = Topics.PAYMENT_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onPaymentEvent(ConsumerRecord<String, DomainEvent> record) {
        handler.handle(record);
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onOrderFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onOrderSecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }

    @KafkaListener(
            topics = Topics.PAYMENT_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onPaymentFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }

    @KafkaListener(
            topics = Topics.PAYMENT_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onPaymentSecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }
}
