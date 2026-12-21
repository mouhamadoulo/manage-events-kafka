package com.formation.eda.order.infrastructure.kafka;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.Topics;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import com.formation.eda.order.application.SagaEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les neuf listeners d'{@code order-service} : <b>trois</b> topics, trois etages chacun.
 *
 * <p>C'est le service qui en ecoute le plus, et ce n'est pas un hasard : il est le seul a devoir
 * connaitre les reponses des trois domaines pour savoir ou en est la commande. Les quatre autres
 * services n'ecoutent qu'un ou deux topics parce qu'ils ne reagissent qu'a un declencheur.
 *
 * <p><b>Ces trois topics n'ont entre eux aucune garantie d'ordre</b> — c'est exactement la raison
 * d'etre des etages de retry ici : un {@code ShipmentCreated} arrive avant son
 * {@code PaymentAuthorized} y attend 5 s, puis 30 s, au lieu de partir en DLT au premier essai
 * (ADR-005).
 *
 * <p>Troisieme service a cette forme apres {@code inventory-service} et {@code shipping-service}.
 * Les neuf declarations restent ecrites a la main — l'attribut {@code topics} exige des constantes
 * de compilation — mais le corps des etages et la verification du cablage ont ete factorises en
 * P6-T9 ({@link RetryStageSupport#processRetryRecord} et {@code RetryStageWiringValidator}).
 *
 * <p>WHY ce service n'ecoute <b>pas</b> {@code shop.order.events.v1}, qu'il alimente pourtant : il
 * n'a rien a apprendre de ses propres faits — il les a ecrits. C'est la phase 8 qui l'y abonnera,
 * pour reconstruire l'agregat depuis son histoire.
 */
@Component
public class SagaListeners {

    private final SagaEventHandler handler;
    private final RetryStageSupport retryStageSupport;

    public SagaListeners(SagaEventHandler handler, RetryStageSupport retryStageSupport) {
        this.handler = handler;
        this.retryStageSupport = retryStageSupport;
    }

    // --- topics metier ----------------------------------------------------------------------

    @KafkaListener(
            topics = Topics.PAYMENT_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onPaymentEvent(ConsumerRecord<String, DomainEvent> record) {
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
            topics = Topics.SHIPPING_EVENTS,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "mainContainerFactory")
    public void onShippingEvent(ConsumerRecord<String, DomainEvent> record) {
        handler.handle(record);
    }

    // --- etages de rejeu --------------------------------------------------------------------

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

    @KafkaListener(
            topics = Topics.SHIPPING_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onShippingFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }

    @KafkaListener(
            topics = Topics.SHIPPING_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onShippingSecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.processRetryRecord(record, handler);
    }
}
