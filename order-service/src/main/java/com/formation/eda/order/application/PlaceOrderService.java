package com.formation.eda.order.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.kafka.observability.LogSafe;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.ProductCatalog;
import com.formation.eda.order.domain.RequestedLine;
import com.formation.eda.order.infrastructure.persistence.OrderEntity;
import com.formation.eda.order.infrastructure.persistence.OrderLineEmbeddable;
import com.formation.eda.order.infrastructure.persistence.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Cas d'usage « placer une commande ».
 *
 * <p>Phase 5 : la commande est persistée, et son événement est écrit dans l'outbox <b>dans la
 * même transaction</b>. Ce service ne publie plus rien lui-même.
 *
 * <p>WHY les deux écritures doivent être une seule transaction : Postgres et Kafka sont deux
 * ressources transactionnelles distinctes, et il n'existe pas de transaction commune. Écrire
 * l'état puis publier perd l'événement si la publication échoue ; publier puis écrire perd la
 * commande, et les consumers ont déjà réagi. {@code DualWriteDemoService} démontre les deux
 * pertes, et la seule sortie est de n'avoir qu'<b>une</b> ressource : l'événement est écrit ici,
 * à côté de l'état, et un processus séparé le publie après le commit.
 *
 * <p>Ce qui est vrai au retour de cette méthode : la commande est durable, et son événement
 * <b>sera</b> publié — ou mis en quarantaine de façon visible. Ce qui n'est plus vrai : savoir
 * sur quelle partition il est parti. Il n'est pas encore parti.
 *
 * <p>WHY {@code @Transactional} est public : Spring ignore <b>en silence</b> cette annotation
 * sur une méthode non publique ({@code publicMethodsOnly} vaut {@code true} par défaut). Une
 * méthode transactionnelle en portée paquet s'exécuterait sans transaction, et les deux
 * écritures se retrouveraient chacune dans la sienne — sans aucun signal.
 *
 * <p>Ce qui ne changera plus : order-service ne sait pas qui consomme {@code OrderPlaced}, et
 * n'appelle aucun autre service. La phase 8 remplacera l'état par l'histoire de l'agrégat, mais
 * pas ce découplage.
 */
@Service
public class PlaceOrderService {

    /** Résultat renvoyé à l'API : l'identité créée, et rien que ce qui est déjà vrai. */
    public record PlacedOrder(String orderId, UUID eventId, long outboxSequence) {
    }

    private final OrderRepository orders;
    private final OutboxWriter outbox;
    private final OrderEventAppender history;
    private final ProductCatalog catalogue;

    public PlaceOrderService(OrderRepository orders, OutboxWriter outbox,
                             OrderEventAppender history, ProductCatalog catalogue) {
        this.orders = orders;
        this.outbox = outbox;
        this.history = history;
        this.catalogue = catalogue;
    }

    /**
     * @param customerId l'identite de l'appelant, etablie par le jeton et <b>jamais</b> par le
     *                   corps de la requete (P12-T8)
     * @param requested  ce que le client demande : des articles et des quantites, sans prix
     */
    @Transactional
    public PlacedOrder placeOrder(String customerId, List<RequestedLine> requested,
                                  String currency, OrderChannel channel) {
        // La tarification est la PREMIERE chose faite, avant toute ecriture : un article inconnu
        // ou une devise incoherente doit refuser la commande entiere, pas en laisser la moitie.
        List<OrderLine> lines = priceLines(requested, currency);
        // L'identite est generee cote serveur : elle devient la cle de partition, donc elle
        // doit exister AVANT l'ecriture. Un identifiant attribue par la base obligerait a
        // publier sans cle — donc a perdre l'ordre — ou a attendre l'insert.
        String orderId = "order-" + UUID.randomUUID();
        OrderPlaced event = OrderPlaced.of(orderId, customerId, lines, currency, channel);

        orders.save(new OrderEntity(
                orderId,
                customerId,
                OrderStatus.PENDING_PAYMENT.name(),
                event.totalAmount(),
                currency,
                Instant.now(),
                // La correlation est celle de l'OrderPlaced qu'on vient de composer : c'est elle
                // que portera un eventuel OrderCancelled par expiration, des mois plus tard.
                event.envelope().correlationId(),
                // Les lignes sont ecrites ICI, dans la meme transaction, parce que c'est elles qui
                // diront plus tard combien de reponses de stock la commande attend (P6-T5, §6.2).
                // Les relire depuis OrderPlaced supposerait que ce service consomme son propre
                // topic — ce qui n'arrive qu'en phase 8.
                lines.stream()
                        .map(line -> new OrderLineEmbeddable(
                                line.sku(), line.quantity(), line.unitPrice()))
                        .toList()));

        // L'histoire de l'agregat, et la projection qu'elle alimente. C'est ici que order_events
        // recoit son premier evenement : la sequence 1 d'une commande, et donc le seul endroit du
        // depot ou un agregat nait.
        history.record(orderId, event);

        long sequence = outbox.write(Topics.ORDER_EVENTS, event);

        return new PlacedOrder(orderId, event.envelope().eventId(), sequence);
    }

    /**
     * Tarife les lignes demandees, ou refuse la commande.
     *
     * <p>WHY le refus est TOTAL : accepter les lignes connues et ignorer les autres rendrait une
     * commande partielle que le client n'a pas demandee, avec un total plus bas que celui qu'il
     * a vu. Et WHY un article inconnu n'est pas tarife zero : « gratuit » et « inexistant » sont
     * deux reponses differentes, et la premiere se facture.
     */
    private List<OrderLine> priceLines(List<RequestedLine> requested, String currency) {
        List<OrderLine> priced = new ArrayList<>(requested.size());
        for (RequestedLine line : requested) {
            ProductCatalog.CatalogPrice price = catalogue.priceOf(line.sku())
                    .orElseThrow(() -> new IllegalArgumentException(
                            // LogSafe : ce message part dans la reponse HTTP ET potentiellement
                            // dans un journal, et le sku vient du client. Un saut de ligne y
                            // fabriquerait une ligne de journal entiere (piege paye en P9-T4),
                            // et dans ce depot les journaux servent de PREUVE.
                            "article inconnu ou retire de la vente : "
                                    + LogSafe.oneLine(line.sku())));

            if (!price.currency().equals(currency)) {
                throw new IllegalArgumentException(
                        "l'article " + LogSafe.oneLine(line.sku()) + " est tarife en "
                                + price.currency() + ", commande demandee en "
                                + LogSafe.oneLine(currency));
            }

            priced.add(new OrderLine(line.sku(), line.quantity(), price.unitPrice()));
        }
        return priced;
    }
}
