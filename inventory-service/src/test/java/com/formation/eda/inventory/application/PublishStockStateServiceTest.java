package com.formation.eda.inventory.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockStateChanged;
import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.Reservation;
import com.formation.eda.inventory.domain.StockState;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * L'amorcage du topic d'etat (P9-T10).
 *
 * <p>Ce qui s'y joue : une {@code KTable} ne connait que les cles dont elle a vu passer un record,
 * donc un article qui n'a pas bouge depuis la creation du topic y est <b>absent</b> — pas a zero.
 * L'amorcage est ce qui rend la table complete, et sa completude fait partie du contrat d'un topic
 * d'etat.
 */
@DisplayName("Amorcage du topic d'etat du stock")
class PublishStockStateServiceTest {

    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final StockLedger ledger = new StockLedger();
    private final PublishStockStateService service = new PublishStockStateService(
            ledger, new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled()));

    private List<StockStateChanged> published() {
        return outboxRepository.written.stream()
                .map(record -> mapper.readValue(record.payload(), StockStateChanged.class))
                .toList();
    }

    @Test
    @DisplayName("tout le stock part sur le topic compacte, un record par article")
    void theWholeStockIsPublished() {
        ledger.rows.add(new StockState("SKU-A", 8, 2));
        ledger.rows.add(new StockState("SKU-B", 0, 5));
        ledger.rows.add(new StockState("SKU-C", 3, 0));

        assertThat(service.publishSnapshot()).isEqualTo(3);

        assertThat(published()).extracting(StockStateChanged::sku,
                        StockStateChanged::available, StockStateChanged::reserved)
                .containsExactly(
                        tuple("SKU-A", 8, 2),
                        // Un article epuise mais entierement promis : zero disponible est un ETAT
                        // normal, et c'est meme le plus interessant a publier.
                        tuple("SKU-B", 0, 5),
                        tuple("SKU-C", 3, 0));
        assertThat(outboxRepository.written).extracting(OutboxRecord::topic)
                .containsOnly(Topics.INVENTORY_STATE);
        // La cle de partition est le sku, et sur ce topic elle est aussi la cle de COMPACTION.
        assertThat(outboxRepository.written).extracting(OutboxRecord::partitionKey)
                .containsExactly("SKU-A", "SKU-B", "SKU-C");
    }

    @Test
    @DisplayName("un amorcage est RACINE : il ne se rattache a aucune affaire")
    void aSnapshotIsARootEvent() {
        ledger.rows.add(new StockState("SKU-A", 8, 2));

        service.publishSnapshot();

        // WHY ce test. Recopier le correlationId de la derniere commande ayant touche l'article
        // designerait une affaire qui n'a rien demande, et poser un causationId pretendrait
        // qu'un evenement a cause cette publication. Une photographie de la base n'a ni l'un ni
        // l'autre : c'est un fait nouveau, et la trace doit pouvoir isoler les debuts de trace
        // par l'ABSENCE de causationId (CLAUDE.md §5).
        assertThat(published()).singleElement().satisfies(state -> {
            assertThat(state.envelope().causationId()).isNull();
            assertThat(state.envelope().isRoot()).isTrue();
            assertThat(state.envelope().correlationId())
                    .isEqualTo(state.envelope().eventId().toString());
            assertThat(state.envelope().aggregateId()).isEqualTo("SKU-A");
        });
    }

    @Test
    @DisplayName("une base vide ne publie rien, et le dit")
    void anEmptyStockPublishesNothing() {
        // Zero n'est pas une erreur ici, mais c'est le chiffre qu'il faut rendre : un amorcage
        // qui ne publie rien sur une base peuplee est un defaut, et seul ce compte le montre.
        assertThat(service.publishSnapshot()).isZero();
        assertThat(outboxRepository.written).isEmpty();
    }

    /** Le stock, en memoire. Seule {@code allStock()} est utilisee par ce cas d'usage. */
    private static final class StockLedger implements InventoryLedger {

        private final List<StockState> rows = new ArrayList<>();

        @Override
        public List<StockState> allStock() {
            return List.copyOf(rows);
        }

        @Override
        public Map<String, Integer> lockAvailable(List<String> skus) {
            throw new UnsupportedOperationException("un amorcage ne verrouille rien");
        }

        @Override
        public StockState reserve(String sku, int quantity) {
            throw new UnsupportedOperationException("un amorcage ne bouge pas le stock");
        }

        @Override
        public StockState release(String sku, int quantity) {
            throw new UnsupportedOperationException("un amorcage ne bouge pas le stock");
        }

        @Override
        public boolean markReleased(String orderId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean claim(Reservation reservation) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Reservation> find(String orderId) {
            throw new UnsupportedOperationException();
        }
    }

    /** Outbox en memoire : seules les deux methodes de l'ecriture sont implementees. */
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
