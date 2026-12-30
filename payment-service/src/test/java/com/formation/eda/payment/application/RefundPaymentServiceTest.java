package com.formation.eda.payment.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentRefunded;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La compensation d'un paiement, face a la relivraison.
 *
 * <p>Ce qui s'y joue tient en une phrase de {@code docs/saga-commande.md} §5.3 : une compensation
 * est idempotente par construction, ou elle ne vaut rien. {@code OrderCancelled} <b>sera</b>
 * relivre — par un etage de retry, par un rejeu depuis la DLT, par une purge de la fenetre de
 * deduplication — et chaque relivraison qui crediterait le client serait de l'argent perdu.
 */
class RefundPaymentServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemoryLedger ledger = new InMemoryLedger();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());
    private final AtomicInteger refundCounter = new AtomicInteger();

    private final RefundPaymentService service = new RefundPaymentService(
            ledger,
            outbox,
            Clock.fixed(Instant.parse("2026-12-19T12:00:00Z"), ZoneOffset.UTC),
            () -> "refund-" + refundCounter.incrementAndGet());

    private static OrderCancelled cancelled(String orderId, String reason) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine("SKU-A", 2, new BigDecimal("60.00"))), "EUR");
        return OrderCancelled.causedBy(placed.envelope(), orderId, "customer-7", reason,
                "peu importe");
    }

    private void givenAuthorized(String orderId) {
        ledger.claim(new PaymentRecord(orderId, "customer-7", PaymentRecord.AUTHORIZED,
                new BigDecimal("120.00"), "EUR", "auth-" + orderId, null, Instant.EPOCH));
    }

    private void givenDeclined(String orderId) {
        ledger.claim(new PaymentRecord(orderId, "customer-7", PaymentRecord.DECLINED,
                new BigDecimal("120.00"), "EUR", null, "LIMIT_EXCEEDED", Instant.EPOCH));
    }

    private List<String> publishedTypes() {
        return outboxRepository.written.stream().map(OutboxRecord::eventType).toList();
    }

    @Test
    @DisplayName("une autorisation est compensee, et le fait est publie")
    void anAuthorizationIsCompensated() {
        givenAuthorized("order-1");
        OrderCancelled cancelled = cancelled("order-1", OrderCancelled.STOCK_UNAVAILABLE);

        assertThat(service.refund(cancelled)).isEqualTo(RefundPaymentService.Outcome.REFUNDED);

        assertThat(publishedTypes()).containsExactly(PaymentRefunded.TYPE);
        OutboxRecord written = outboxRepository.written.getFirst();
        assertThat(written.topic()).isEqualTo(Topics.PAYMENT_EVENTS);
        assertThat(written.partitionKey()).isEqualTo("order-1");

        PaymentRefunded refunded = mapper.readValue(written.payload(), PaymentRefunded.class);
        // Le montant et l'autorisation viennent de la BASE, pas du message qui a demande
        // d'annuler : c'est ce service qui sait ce qui a ete engage.
        assertThat(refunded.amount()).isEqualByComparingTo("120.00");
        assertThat(refunded.authorizationId()).isEqualTo("auth-order-1");
        assertThat(refunded.refundId()).isEqualTo("refund-1");
        assertThat(refunded.envelope().causationId())
                .isEqualTo(cancelled.envelope().eventId().toString());
        assertThat(refunded.envelope().correlationId())
                .isEqualTo(cancelled.envelope().correlationId());
    }

    @Test
    @DisplayName("une annulation relivree ne credite pas le client deux fois")
    void aRedeliveredCancellationRefundsOnlyOnce() {
        givenAuthorized("order-2");
        OrderCancelled cancelled = cancelled("order-2", OrderCancelled.STOCK_UNAVAILABLE);

        assertThat(service.refund(cancelled)).isEqualTo(RefundPaymentService.Outcome.REFUNDED);
        assertThat(service.refund(cancelled)).isEqualTo(RefundPaymentService.Outcome.ALREADY_REFUNDED);

        assertThat(publishedTypes()).containsExactly(PaymentRefunded.TYPE);
        assertThat(ledger.refundOf("order-2")).isEqualTo("refund-1");
    }

    @Test
    @DisplayName("deux annulations DISTINCTES de la meme commande ne remboursent qu'une fois")
    void twoDistinctCancellationsRefundOnlyOnce() {
        // Pas la meme chose que la relivraison : deux evenements d'eventId differents, que
        // l'idempotence par processed_event ne rattraperait PAS. Seul l'etat de la base l'arrete,
        // et c'est pour cela que la deduplication et l'etat metier sont deux choses distinctes
        // (ADR-004 §4).
        givenAuthorized("order-3");

        assertThat(service.refund(cancelled("order-3", OrderCancelled.STOCK_UNAVAILABLE)))
                .isEqualTo(RefundPaymentService.Outcome.REFUNDED);
        assertThat(service.refund(cancelled("order-3", OrderCancelled.TIMEOUT)))
                .isEqualTo(RefundPaymentService.Outcome.ALREADY_REFUNDED);

        assertThat(publishedTypes()).containsExactly(PaymentRefunded.TYPE);
    }

    @Test
    @DisplayName("un paiement refuse n'a rien a compenser")
    void aDeclinedPaymentHasNothingToCompensate() {
        // §5.1, et c'est le chemin le plus frequent : payer AVANT de reserver rend l'annulation
        // pour refus de paiement entierement gratuite.
        givenDeclined("order-4");

        assertThat(service.refund(cancelled("order-4", OrderCancelled.PAYMENT_DECLINED)))
                .isEqualTo(RefundPaymentService.Outcome.NOTHING_TO_REFUND);

        assertThat(publishedTypes()).isEmpty();
        assertThat(ledger.refundOf("order-4")).isNull();
    }

    @Test
    @DisplayName("une annulation sans decision prealable est MEMORISEE, pas ignoree")
    void acancellationWithoutAnyDecisionIsRemembered() {
        // §6.4. Sortir normalement marquerait l'evenement traite, et la commande resterait
        // annulee avec un paiement autorise une seconde plus tard que PLUS RIEN ne rembourserait.
        assertThat(service.refund(cancelled("order-5", OrderCancelled.TIMEOUT)))
                .isEqualTo(RefundPaymentService.Outcome.CANCELLATION_REMEMBERED);

        // Rien a rembourser, donc rien a publier : la memoire n'est pas un fait metier, c'est
        // une precaution interne a ce service.
        assertThat(publishedTypes()).isEmpty();
        assertThat(ledger.find("order-5")).get()
                .extracting(PaymentRecord::status).isEqualTo(PaymentRecord.CANCELLED);
    }

    @Test
    @DisplayName("la memoire posee fait refuser l'autorisation qui arrive apres")
    void therememberedCancellationBlocksTheLateAuthorization() {
        // LE scenario de §6.4, bout en bout : l'OrderCancelled double l'OrderPlaced reste dans un
        // etage de retry. Sans la memoire, ce service autoriserait une commande morte et
        // debiterait un client que plus aucun evenement ne viendrait rembourser.
        service.refund(cancelled("order-6", OrderCancelled.TIMEOUT));

        // C'est la CLE PRIMAIRE qui refuse, pas une verification : la memoire occupe la ligne.
        assertThat(ledger.claim(new PaymentRecord("order-6", "customer-7",
                PaymentRecord.AUTHORIZED, new BigDecimal("120.00"), "EUR", "auth-tardive", null,
                Instant.parse("2026-12-20T10:00:00Z")))).isFalse();
    }

    @Test
    @DisplayName("une annulation relivree ne repose pas la memoire")
    void aredeliveredCancellationDoesNotRewriteTheMemo() {
        service.refund(cancelled("order-7", OrderCancelled.TIMEOUT));

        assertThat(service.refund(cancelled("order-7", OrderCancelled.TIMEOUT)))
                .isEqualTo(RefundPaymentService.Outcome.CANCELLATION_REMEMBERED);

        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une decision arrivee pendant la memorisation fait reessayer")
    void adecisionLandingDuringTheMemoIsRetried() {
        // La fenetre entre la lecture et l'ecriture est etroite, pas inexistante : un autre
        // thread traitant l'OrderPlaced depuis .retry-1 peut inserer sa decision entre les deux.
        // Le prochain passage la lira et remboursera — c'est a cela que servent les etages.
        ledger.claimOnNextFind(() -> ledger.claim(new PaymentRecord("order-8", "customer-7",
                PaymentRecord.AUTHORIZED, new BigDecimal("120.00"), "EUR", "auth-course", null,
                Instant.parse("2026-12-20T10:00:00Z"))));

        assertThatThrownBy(() -> service.refund(cancelled("order-8", OrderCancelled.TIMEOUT)))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("order-8");

        assertThat(publishedTypes()).isEmpty();
    }

    // --- doublures en memoire -------------------------------------------------------------

    private static final class InMemoryLedger implements PaymentLedger {

        private final Map<String, PaymentRecord> records = new TreeMap<>();
        private final Map<String, String> refunds = new TreeMap<>();
        private Runnable afterNextFind;

        /** Simule une ecriture concurrente glissee entre la lecture et la prise. */
        void claimOnNextFind(Runnable concurrent) {
            this.afterNextFind = concurrent;
        }

        String refundOf(String orderId) {
            return refunds.get(orderId);
        }

        @Override
        public boolean claim(PaymentRecord record) {
            return records.putIfAbsent(record.orderId(), record) == null;
        }

        @Override
        public boolean refund(String orderId, String refundId, Instant refundedAt) {
            PaymentRecord record = records.get(orderId);
            if (record == null || !record.isAuthorized()) {
                return false;
            }
            return refunds.putIfAbsent(orderId, refundId) == null;
        }

        @Override
        public Optional<PaymentRecord> find(String orderId) {
            Optional<PaymentRecord> found = Optional.ofNullable(records.get(orderId));
            if (afterNextFind != null) {
                Runnable concurrent = afterNextFind;
                afterNextFind = null;
                concurrent.run();
            }
            return found;
        }
    }

    private static final class RecordingOutboxRepository implements OutboxRepository {

        private final List<OutboxRecord> written = new ArrayList<>();
        private final Map<String, Long> sequences = new LinkedHashMap<>();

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
