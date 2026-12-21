package com.formation.eda.shipping.infrastructure.kafka;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.Topics;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import com.formation.eda.shipping.application.ShippingEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les six listeners de shipping-service : deux topics, trois etages chacun.
 *
 * <p>Deuxieme service a cette forme apres {@code inventory-service}. Les six declarations restent
 * ecrites a la main — l'attribut {@code topics} exige des constantes de compilation — mais le corps
 * des etages et la verification du cablage ont ete factorises en P6-T9
 * ({@link RetryStageSupport#processRetryRecord} et {@code RetryStageWiringValidator}).
 *
 * <p>WHY ecouter {@code shop.order.events.v1} alors que l'expedition se declenche sur le stock : ce
 * service a besoin de la <b>liste des articles attendus</b> pour savoir quand une commande est
 * complete. {@code StockReserved} ne porte qu'un article a la fois (§6.2), et ne peut donc pas
 * repondre a « est-ce le dernier ? ».
 *
 * <p>WHY les deux topics ont leurs propres etages de retry : c'est par la que passe le desordre
 * entre topics — un {@code StockReserved} arrive avant son {@code OrderPlaced} y attend, puis
 * reessaie.
 */
@Component
public class ShippingListeners {

    private final ShippingEventHandler handler;
    private final RetryStageSupport retryStageSupport;

    public ShippingListeners(ShippingEventHandler handler, RetryStageSupport retryStageSupport) {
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
            topics = Topics.INVENTORY_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onInventoryEvent(ConsumerRecord<String, DomainEvent> record) {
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
            topics = Topics.INVENTORY_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onInventoryFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }

    @KafkaListener(
            topics = Topics.INVENTORY_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onInventorySecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }
}
