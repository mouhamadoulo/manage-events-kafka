package com.formation.eda.order.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.outbox.EventPublisher;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.infrastructure.persistence.OrderEntity;
import com.formation.eda.order.infrastructure.persistence.OrderLineEmbeddable;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * <b>Ce service contient volontairement le mauvais code.</b> C'est sa seule raison d'exister.
 *
 * <p>Il écrit l'état en base, commite, puis publie — l'ordre naïf, celui qu'on écrit sans y
 * penser. Un échec de publication laisse alors une commande durablement en base dont
 * <b>aucun consumer n'entendra jamais parler</b>. L'inverse (publier d'abord) ne résout rien :
 * il déplace la perte, et un consumer réagit à un fait qui n'a pas eu lieu.
 *
 * <p>Il est sous profil {@code lab}, il n'est atteignable par aucun endpoint, et
 * {@code DualWriteLossIT} s'appuie dessus pour que la perte soit <b>reproductible</b> — c'est
 * ce qui permet à la fiche {@code docs/patterns/05-outbox-transactionnel.md} de montrer le
 * problème avant la solution. Sans cette phrase et ce profil, ce fichier serait juste un bug.
 *
 * <p>Le chemin correct est {@link PlaceOrderService} : état et événement dans la <b>même</b>
 * transaction, publication par l'outbox, après le commit.
 *
 * <p>WHY un {@link TransactionTemplate} fermé avant l'envoi, et non {@code @Transactional}
 * autour des deux : avec une transaction englobante, l'exception du publisher annulerait
 * l'écriture, et le test démontrerait exactement l'inverse de ce qu'il prétend — il serait vert
 * et ne prouverait rien.
 */
@Service
@Profile("lab")
public class DualWriteDemoService {

    private final OrderRepository orders;
    private final EventPublisher eventPublisher;
    private final TransactionTemplate transactions;

    public DualWriteDemoService(OrderRepository orders,
                                EventPublisher eventPublisher,
                                TransactionTemplate transactions) {
        this.orders = orders;
        this.eventPublisher = eventPublisher;
        this.transactions = transactions;
    }

    /**
     * Base d'abord, publication ensuite. L'événement est perdu si la publication échoue.
     *
     * @return l'identifiant de la commande écrite — elle survit à l'échec, c'est le problème
     */
    public String placeOrderTheWrongWay(String customerId, List<OrderLine> lines, String currency) {
        OrderPlaced event = OrderPlaced.of("order-" + UUID.randomUUID(), customerId, lines, currency);

        // Transaction FERMEE ici : a partir de cette ligne, la commande est durable.
        transactions.executeWithoutResult(status -> orders.save(entityOf(event)));

        // Et maintenant, le vide : plus aucune transaction ne couvre ce qui suit.
        eventPublisher.publish(Topics.ORDER_EVENTS, event);

        return event.orderId();
    }

    /**
     * Publication d'abord, base ensuite. La commande est perdue si l'écriture échoue — et les
     * consumers ont déjà réagi.
     *
     * <p>Cette moitié du problème est la plus souvent oubliée : elle fait croire qu'il suffit
     * d'inverser l'ordre.
     */
    public String placeOrderTheWrongWayReversed(String customerId, List<OrderLine> lines, String currency) {
        OrderPlaced event = OrderPlaced.of("order-" + UUID.randomUUID(), customerId, lines, currency);

        eventPublisher.publish(Topics.ORDER_EVENTS, event);

        // L'evenement est deja parti. Tout echec ici est irrattrapable.
        throw new IllegalStateException(
                "ecriture en base refusee apres publication : la commande n'existe pas, "
                        + "mais les consumers ont deja recu OrderPlaced");
    }

    private static OrderEntity entityOf(OrderPlaced event) {
        return new OrderEntity(
                event.orderId(),
                event.customerId(),
                OrderStatus.PENDING_PAYMENT.name(),
                event.totalAmount(),
                event.currency(),
                Instant.now(),
                event.envelope().correlationId(),
                event.lines().stream()
                        .map(line -> new OrderLineEmbeddable(
                                line.sku(), line.quantity(), line.unitPrice()))
                        .toList());
    }
}
