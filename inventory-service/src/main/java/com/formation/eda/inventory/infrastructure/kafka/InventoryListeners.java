package com.formation.eda.inventory.infrastructure.kafka;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.Topics;
import com.formation.eda.inventory.application.InventoryEventHandler;
import com.formation.eda.kafka.reliability.ConsumerReliabilityProperties;
import com.formation.eda.kafka.reliability.RetryStageSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Les six listeners d'inventory-service : deux topics, trois etages chacun.
 *
 * <p>C'est le premier service de la saga a consommer <b>deux</b> topics metier, et le nombre de
 * methodes le montre : 2 topics × (principal + 2 etages de retry). Avec cinq services, la phase 6
 * atteindra la limite de ce que {@code @KafkaListener} permet d'ecrire a la main — l'attribut
 * {@code topics} exige des constantes de compilation, donc ni boucle ni liste calculee. C'est une
 * dette assumee et visible, pas un oubli ; elle sera tranchee en P6-T9, avec les cinq services
 * ecrits et non avant.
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

    private static final Logger log = LoggerFactory.getLogger(InventoryListeners.class);

    /** Nombre d'etages ecoutes par topic. Doit rester egal au nombre de methodes de retry. */
    static final int LISTENED_STAGES = 2;

    private final InventoryEventHandler handler;
    private final RetryStageSupport retryStageSupport;

    public InventoryListeners(InventoryEventHandler handler,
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
            topics = Topics.PAYMENT_EVENTS_RETRY_1,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onPaymentFirstRetryStage(ConsumerRecord<String, DomainEvent> record) {
        processRetry(record);
    }

    @KafkaListener(
            topics = Topics.PAYMENT_EVENTS_RETRY_2,
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "retryContainerFactory")
    public void onPaymentSecondRetryStage(ConsumerRecord<String, DomainEvent> record) {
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
