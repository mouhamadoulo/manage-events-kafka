package com.formation.eda.payment.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.payment.domain.AuthorizationPolicy;
import com.formation.eda.payment.domain.PaymentLedger;
import com.formation.eda.payment.domain.PaymentRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Le cas d'usage du service, teste sans base ni broker.
 *
 * <p>Ce qui est verifie ici est la <b>forme</b> de la participation a la saga : un evenement
 * entrant, une decision, une ligne d'etat, un evenement sortant dans l'outbox — et surtout le
 * comportement au deuxieme passage du meme {@code OrderPlaced}, qui est la situation normale en
 * presence de retry (phase 4), pas un cas limite.
 */
class AuthorizePaymentServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemoryLedger ledger = new InMemoryLedger();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());

    private final AuthorizePaymentService service = new AuthorizePaymentService(
            ledger,
            new AuthorizationPolicy(new BigDecimal("500.00")),
            outbox,
            Clock.fixed(Instant.parse("2026-12-19T10:00:00Z"), ZoneOffset.UTC),
            () -> "auth-fixe");

    private static OrderPlaced order(String orderId, String customerId, String unitPrice) {
        return OrderPlaced.of(
                orderId,
                customerId,
                List.of(new OrderLine("SKU-1", 1, new BigDecimal(unitPrice))),
                "EUR");
    }

    @Test
    @DisplayName("commande sous le plafond : etat AUTHORIZED et PaymentAuthorized dans l'outbox")
    void authorizesAndWritesTheEventToTheOutbox() {
        OrderPlaced placed = order("order-1", "customer-7", "120.00");

        AuthorizePaymentService.Outcome outcome = service.authorize(placed);

        assertThat(outcome).isEqualTo(AuthorizePaymentService.Outcome.AUTHORIZED);

        PaymentRecord stored = ledger.find("order-1").orElseThrow();
        assertThat(stored.status()).isEqualTo("AUTHORIZED");
        assertThat(stored.authorizationId()).isEqualTo("auth-fixe");
        assertThat(stored.declineReason()).isNull();

        assertThat(outboxRepository.written).hasSize(1);
        OutboxRecord row = outboxRepository.written.getFirst();
        // Le topic du paiement, pas celui de la commande : chaque service publie chez lui.
        assertThat(row.topic()).isEqualTo(Topics.PAYMENT_EVENTS);
        assertThat(row.eventType()).isEqualTo(PaymentAuthorized.TYPE);
        // La cle de partition porte l'ordre : tous les evenements de cette commande la partagent.
        assertThat(row.partitionKey()).isEqualTo("order-1");

        PaymentAuthorized event = mapper.readValue(row.payload(), PaymentAuthorized.class);
        assertThat(event.amount()).isEqualByComparingTo(placed.totalAmount());
        assertThat(event.authorizationId()).isEqualTo("auth-fixe");
        // La trace de bout en bout tient : meme affaire, chainon ajoute.
        assertThat(event.envelope().correlationId()).isEqualTo(placed.envelope().correlationId());
        assertThat(event.envelope().causationId()).isEqualTo(placed.envelope().eventId().toString());
    }

    @Test
    @DisplayName("au-dessus du plafond : etat DECLINED et PaymentDeclined dans l'outbox")
    void declinesAndWritesTheEventToTheOutbox() {
        AuthorizePaymentService.Outcome outcome =
                service.authorize(order("order-2", "customer-7", "900.00"));

        assertThat(outcome).isEqualTo(AuthorizePaymentService.Outcome.DECLINED);

        PaymentRecord stored = ledger.find("order-2").orElseThrow();
        assertThat(stored.status()).isEqualTo("DECLINED");
        assertThat(stored.declineReason()).isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
        // Rien n'a ete autorise, donc aucune reference d'autorisation a annuler plus tard.
        assertThat(stored.authorizationId()).isNull();

        OutboxRecord row = outboxRepository.written.getFirst();
        assertThat(row.eventType()).isEqualTo(PaymentDeclined.TYPE);
        assertThat(mapper.readValue(row.payload(), PaymentDeclined.class).reason())
                .isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
    }

    @Test
    @DisplayName("un refus n'est PAS une panne : le service rend la main sans lever")
    void aDeclineIsNotAFailure() {
        // WHY ce test : si un refus levait, il partirait dans les etages de retry, serait
        // reessaye deux fois, puis finirait en DLT — et la commande resterait en attente de
        // paiement pour toujours, sans que personne ne soit prevenu. Un refus se publie.
        assertThat(service.authorize(order("order-3", "customer-nsf", "10.00")))
                .isEqualTo(AuthorizePaymentService.Outcome.DECLINED);
        assertThat(outboxRepository.written).hasSize(1);
    }

    @Test
    @DisplayName("deuxieme passage du meme OrderPlaced : aucun second evenement")
    void theSecondDeliveryChangesNothing() {
        OrderPlaced placed = order("order-4", "customer-7", "120.00");

        service.authorize(placed);
        AuthorizePaymentService.Outcome second = service.authorize(placed);

        // WHY cette idempotence EN PLUS de processed_event : les deux repondent a des questions
        // differentes (ADR-004 §4). processed_event dit « ai-je deja vu cet eventId, dans ce
        // groupe » — il s'oublie au bout de 30 jours et ne couvre pas deux evenements distincts
        // portant sur la meme commande. La table payment dit « cette commande a deja une
        // decision », ce qui est vrai pour toujours. Sans elle, un rejeu manuel depuis la DLT,
        // ou une purge de la fenetre de deduplication, autoriserait deux fois le meme paiement.
        assertThat(second).isEqualTo(AuthorizePaymentService.Outcome.ALREADY_DECIDED);
        assertThat(outboxRepository.written).hasSize(1);
        assertThat(ledger.find("order-4").orElseThrow().authorizationId()).isEqualTo("auth-fixe");
    }

    @Test
    @DisplayName("deux commandes du meme client sont decidees independamment")
    void ordersAreDecidedIndependently() {
        service.authorize(order("order-5", "customer-7", "120.00"));
        service.authorize(order("order-6", "customer-7", "900.00"));

        // La cle de l'idempotence metier est la COMMANDE, pas le client : deux commandes du meme
        // client sont deux engagements distincts.
        assertThat(ledger.find("order-5").orElseThrow().status()).isEqualTo("AUTHORIZED");
        assertThat(ledger.find("order-6").orElseThrow().status()).isEqualTo("DECLINED");
        assertThat(outboxRepository.written).hasSize(2);
    }

    @Test
    @DisplayName("une commande deja annulee n'est pas autorisee, et rien n'est publie")
    void analreadyCancelledOrderIsNotAuthorized() {
        // §6.4 : l'OrderCancelled d'une commande expiree a double son OrderPlaced, reste dans un
        // etage de retry. Sans la memoire, ce service debiterait un client pour une commande
        // morte — et plus aucun evenement ne viendrait rembourser, l'OrderCancelled etant deja
        // consomme.
        ledger.rememberCancellation("order-annulee", "customer-7",
                Instant.parse("2026-12-20T10:00:00Z"));

        assertThat(service.authorize(order("order-annulee", "customer-7", "10.00")))
                .isEqualTo(AuthorizePaymentService.Outcome.ORDER_ALREADY_CANCELLED);

        // Distinct d'ALREADY_DECIDED : la commande n'a pas eu de decision, elle est morte avant.
        // Les confondre rendrait invisible le seul endroit ou l'on constate qu'une autorisation
        // a ete EVITEE.
        assertThat(outboxRepository.written).isEmpty();
        assertThat(ledger.find("order-annulee").orElseThrow().status()).isEqualTo("CANCELLED");
    }

    /** Registre en memoire : meme contrat que la table {@code payment}, sans Postgres. */
    private static final class InMemoryLedger implements PaymentLedger {

        private final Map<String, PaymentRecord> rows = new HashMap<>();

        @Override
        public boolean claim(PaymentRecord record) {
            // Reproduit « insert ... on conflict (order_id) do nothing » : la premiere ecriture
            // gagne, les suivantes repondent false sans rien changer.
            return rows.putIfAbsent(record.orderId(), record) == null;
        }

        @Override
        public boolean refund(String orderId, String refundId, Instant refundedAt) {
            // Hors sujet pour ce cas d'usage : l'autorisation ne rembourse rien. Repondre false
            // plutot que lever, pour qu'un appel accidentel se voie comme « rien a defaire » et
            // non comme une panne de la doublure.
            return false;
        }

        @Override
        public Optional<PaymentRecord> find(String orderId) {
            return Optional.ofNullable(rows.get(orderId));
        }
    }

    /** Outbox en memoire : seules les deux methodes utilisees a l'ecriture sont implementees. */
    private static final class RecordingOutboxRepository implements OutboxRepository {

        private final List<OutboxRecord> written = new ArrayList<>();
        private final Map<String, Long> sequences = new HashMap<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            return sequences.merge(aggregateId, 1L, Long::sum);
        }

        @Override
        public long insert(OutboxRecord record) {
            written.add(record);
            return written.size();
        }

        @Override
        public OptionalLong lastPublishedSequence(String aggregateId) {
            return OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            return List.of();
        }
    }
}
