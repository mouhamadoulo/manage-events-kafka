package com.formation.eda.shipping.infrastructure.kafka;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.Topics;
import com.formation.eda.kafka.reliability.ConsumerReliabilityProperties;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import com.formation.eda.shipping.application.ShippingEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les six listeners de shipping-service : deux topics, trois etages chacun.
 *
 * <p>Deuxieme service a cette forme apres {@code inventory-service}, et c'est ce qui tranche la
 * question : la repetition est reelle, et la factorisation est a faire en P6-T9, avec les cinq
 * services ecrits. L'attribut {@code topics} exigeant des constantes de compilation, il n'y a ni
 * boucle ni liste calculee possible sans quitter {@code @KafkaListener}.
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

    private static final Logger log = LoggerFactory.getLogger(ShippingListeners.class);

    /** Nombre d'etages ecoutes par topic. Doit rester egal au nombre de methodes de retry. */
    static final int LISTENED_STAGES = 2;

    private final ShippingEventHandler handler;
    private final RetryStageSupport retryStageSupport;

    public ShippingListeners(ShippingEventHandler handler,
                             RetryStageSupport retryStageSupport,
                             ConsumerReliabilityProperties properties) {
        // Echoue au DEMARRAGE si la configuration declare un nombre d'etages different de celui
        // qu'on ecoute : un etage configure sans listener bloque sa partition, un listener sans
        // delai configure envoie en DLT sans attendre. Les deux sont silencieux a l'execution.
        properties.requireStageCount(LISTENED_STAGES);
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
        processRetry(record);
    }

    @KafkaListener(
            topics = Topics.ORDER_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onOrderSecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        processRetry(record);
    }

    @KafkaListener(
            topics = Topics.INVENTORY_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onInventoryFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        processRetry(record);
    }

    @KafkaListener(
            topics = Topics.INVENTORY_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onInventorySecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
        processRetry(record);
    }

    /**
     * {@link RetryStageSupport#requireDue} est la seule chose que les etages ajoutent : le delai se
     * compte depuis la publication d'origine, et un record arrive trop tot doit <b>lever</b> pour
     * que sa partition soit mise en pause — sortir normalement le perdrait en silence, la marque
     * d'idempotence etant deja posee.
     */
    private void processRetry(ConsumerRecord<String, DomainEvent> record) {
        retryStageSupport.requireDue(record);
        log.info("reessai depuis {} partition={} offset={}",
                record.topic(), record.partition(), record.offset());
        handler.handle(record);
    }
}
