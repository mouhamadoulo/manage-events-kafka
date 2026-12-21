package com.formation.eda.notification.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.reliability.DomainEventHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * L'effet metier de notification-service, en un seul endroit.
 *
 * <p>WHY un handler separe des listeners : les <b>trois</b> listeners — topic principal,
 * {@code .retry-1}, {@code .retry-2} — doivent produire exactement le meme effet. Dupliquer le
 * traitement dans chacun serait la facon la plus sure de les faire diverger, et une divergence
 * entre un etage de retry et le topic principal ne se verrait qu'en panne, c'est-a-dire au pire
 * moment.
 *
 * <p>Les listeners restent dans ce service plutot que dans {@code common-kafka} : trois
 * methodes de quatre lignes, contre une abstraction de handler generique dont on ne connaitra
 * la bonne forme qu'en phase 6, avec 5 services et 2 etages chacun. A revoir en P6-T1.
 */
@Component
public class OrderNotificationHandler implements DomainEventHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderNotificationHandler.class);

    private final EventCounters counters;
    private final FaultInjection faultInjection;

    public OrderNotificationHandler(EventCounters counters, FaultInjection faultInjection) {
        this.counters = counters;
        this.faultInjection = faultInjection;
    }

    /**
     * @throws com.formation.eda.kafka.reliability.TransientProcessingException panne injectee,
     *         profil {@code lab} uniquement
     * @throws com.formation.eda.kafka.reliability.NonRetryableEventException panne definitive
     *         injectee, profil {@code lab} uniquement
     */
    @Override
    public void handle(ConsumerRecord<String, DomainEvent> record) {
        DomainEvent event = record.value();

        // Valeur nulle : tombstone (legitime sur un topic compacte, aberrant ici) ou echec de
        // deserialisation passe par ErrorHandlingDeserializer. Sans ce garde-fou c'est une NPE,
        // donc un echec de traitement, donc un trajet complet par les etages de retry pour un
        // message qui n'en contient rien.
        //
        // WHY on ne teste PAS event.envelope() == null : le constructeur compact d'OrderPlaced
        // fait requireNonNull(envelope), donc un OrderPlaced sans enveloppe n'existe pas. Le
        // tester donnait une branche morte — et, pire, une branche qui sortait NORMALEMENT
        // apres que l'intercepteur a pose la marque, c'est-a-dire la forme exacte du bug dont
        // toute cette phase parle.
        if (event == null) {
            log.warn("ignore un message sans payload exploitable : cle={} topic={} partition={} offset={}",
                    record.key(), record.topic(), record.partition(), record.offset());
            return;
        }

        // P6-T6 : shop.order.events.v1 porte TROIS types depuis que order-service y publie ses
        // deux faits terminaux. Ce service n'en traite qu'un — notifier sur OrderCompleted et
        // OrderCancelled viendra avec le read-side de la phase 7 — mais la propriete
        // json.value.type qui tenait lieu d'aiguillage jusqu'ici envoyait les deux autres en DLT
        // EN LES FAISANT PASSER POUR UNE PANNE (CLAUDE.md §5). Le tri se fait donc ici, et la
        // sortie est NORMALE : il n'y a rien a faire, donc rien a perdre.
        if (!(event instanceof OrderPlaced placed)) {
            log.info("type {} non traite par ce service, ignore : topic={} partition={} offset={}",
                    event.envelope().eventType(), record.topic(), record.partition(),
                    record.offset());
            return;
        }

        // AVANT l'effet : une panne injectee doit empecher l'effet, pas s'y ajouter.
        faultInjection.check(record.headers(), event.envelope().eventId());

        long rank = counters.record(record.partition());

        // Ecart entre l'instant du fait metier et l'instant de reception : la latence reelle de
        // la chaine, bout en bout. Sur un record venu d'un etage de retry, elle inclut le delai
        // de l'etage — c'est voulu, c'est ce que le client a reellement attendu.
        Duration lag = Duration.between(event.envelope().occurredAt(), Instant.now());

        log.info("traite #{} {} cle={} topic={} partition={} offset={} latence={} ms client={} total={} {}",
                rank, event.envelope().eventType(), record.key(), record.topic(),
                record.partition(), record.offset(), lag.toMillis(),
                placed.customerId(), placed.totalAmount(), placed.currency());
    }
}
