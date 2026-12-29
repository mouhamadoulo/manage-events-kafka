package com.formation.eda.analytics.api;

import com.formation.eda.analytics.domain.CustomerBurst;
import com.formation.eda.analytics.domain.StockPosition;
import com.formation.eda.analytics.infrastructure.stream.FraudDetectionTopology;
import com.formation.eda.analytics.infrastructure.stream.StockEnrichmentTopology;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.UnknownStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreType;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Les Interactive Queries, sans broker : seul le service de requete est simule.
 *
 * <p>Ce qui est verifie ici ne l'est nulle part ailleurs — un endpoint qui ferme mal son
 * iterateur, qui confond une indisponibilite avec une panne, ou qui perd le compte d'une rafale
 * repond <b>200 avec un corps plausible</b>.
 */
class StateStoreControllerTest {

    private static final Instant T0 = Instant.parse("2026-12-27T10:00:00Z");

    private final InteractiveQueryService queries = mock(InteractiveQueryService.class);
    private final StateStoreController controller = new StateStoreController(queries);

    @Test
    @DisplayName("la table de stock est rendue triee par SKU")
    void theStockTableIsSortedBySku() {
        givenStock(List.of(
                KeyValue.pair("SKU-9", StockPosition.empty("SKU-9")),
                KeyValue.pair("SKU-1", StockPosition.empty("SKU-1")),
                KeyValue.pair("SKU-5", StockPosition.empty("SKU-5"))));

        assertThat(controller.allStock()).extracting(StockPosition::sku)
                .containsExactly("SKU-1", "SKU-5", "SKU-9");
    }

    @Test
    @DisplayName("l'iterateur du store est ferme")
    void theStoreIteratorIsClosed() {
        // WHY: un iterateur non ferme fuit — en memoire ici, en descripteurs avec RocksDB — et
        // rien dans la reponse ne le montre. Seule une assertion sur close() le garde.
        RecordingIterator<String, StockPosition> it = givenStock(
                List.of(KeyValue.pair("SKU-1", StockPosition.empty("SKU-1"))));

        controller.allStock();

        assertThat(it.closed).isTrue();
    }

    @Test
    @DisplayName("un SKU absent de la table donne 404")
    void theMissingSkuGivesNotFound() {
        ReadOnlyKeyValueStore<String, StockPosition> store = keyValueStore();
        when(store.get("SKU-INCONNU")).thenReturn(null);

        assertThatThrownBy(() -> controller.stockBySku("SKU-INCONNU"))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    @DisplayName("la vue d'une rafale porte le compte que l'agregat cache")
    void theViewCarriesTheCountTheAggregateHides() {
        CustomerBurst burst = CustomerBurst.empty("cust-1")
                .with("order-a", T0).with("order-b", T0.plusSeconds(10));
        givenBursts("cust-1", List.of(KeyValue.pair(T0.toEpochMilli(), burst)));

        List<BurstWindowView> views = controller.burstsByCustomer("cust-1", null);

        assertThat(views).hasSize(1);
        BurstWindowView view = views.getFirst();
        assertThat(view.orderCount()).isEqualTo(2);
        assertThat(view.sampleIsPartial()).isFalse();
        assertThat(view.windowStart()).isEqualTo(T0);
        // La fin vient de la topologie, pas d'une constante recopiee ici.
        assertThat(view.windowEnd()).isEqualTo(T0.plus(FraudDetectionTopology.WINDOW_SIZE));
    }

    @Test
    @DisplayName("rendre l'agregat tel quel perdrait le compte : c'est pourquoi la vue existe")
    void theAggregateWouldLoseTheCountOnTheWire() {
        // WHY: count() et truncated() sont @JsonIgnore pour que le CHANGELOG du store ne porte
        // pas de champ fantome. L'annotation est juste pour le store et fausse pour l'API. Ce
        // test fige la raison d'etre de BurstWindowView ; sans lui, un « simplifions, rendons
        // l'agregat » passerait toutes les autres assertions.
        JsonMapper mapper = JsonMapper.builder().build();
        CustomerBurst burst = CustomerBurst.empty("cust-1").with("order-a", T0);

        assertThat(mapper.writeValueAsString(burst)).doesNotContain("count");
        assertThat(mapper.writeValueAsString(BurstWindowView.of(burst, T0, Duration.ofMinutes(1))))
                .contains("orderCount");
    }

    @Test
    @DisplayName("un lookback nul ou negatif est refuse")
    void theNonPositiveLookbackIsRejected() {
        for (Duration bad : List.of(Duration.ZERO, Duration.ofMinutes(-5))) {
            assertThatThrownBy(() -> controller.burstsByCustomer("cust-1", bad))
                    .isInstanceOf(ResponseStatusException.class)
                    .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
        }
    }

    @Test
    @DisplayName("un client sans fenetre donne une liste vide, pas 404")
    void theCustomerWithoutWindowGivesAnEmptyList() {
        // Un store FENETRE ne distingue pas « client inconnu » de « rien fait dans
        // l'intervalle » : repondre 404 affirmerait la premiere sans pouvoir la savoir.
        givenBursts("cust-muet", List.of());

        assertThat(controller.burstsByCustomer("cust-muet", Duration.ofHours(2))).isEmpty();
    }

    @Test
    @DisplayName("un store inconnu est 500, pas 503")
    void theUnknownStoreIsAnError() {
        // WHY: UnknownStateStoreException HERITE d'InvalidStateStoreException. Sans handler
        // dedie, un defaut de cablage se presenterait en 503, donc comme un etat transitoire qui
        // finira par passer. Il ne passera jamais.
        assertThat(InvalidStateStoreException.class)
                .isAssignableFrom(UnknownStateStoreException.class);

        ResponseEntity<?> response =
                controller.unknownStore(new UnknownStateStoreException("pas de store ici"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
    }

    @Test
    @DisplayName("un store pas encore pret est 503 avec Retry-After")
    void theStoreNotReadyIsTemporary() {
        ResponseEntity<?> response =
                controller.storeNotReady(new InvalidStateStoreException("en restauration"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
    }

    @SuppressWarnings("unchecked")
    private ReadOnlyKeyValueStore<String, StockPosition> keyValueStore() {
        ReadOnlyKeyValueStore<String, StockPosition> store = mock(ReadOnlyKeyValueStore.class);
        when((ReadOnlyKeyValueStore<String, StockPosition>) queries.getQueryableStore(
                eq(StockEnrichmentTopology.STOCK_STORE), any(QueryableStoreType.class)))
                .thenReturn(store);
        return store;
    }

    private RecordingIterator<String, StockPosition> givenStock(
            List<KeyValue<String, StockPosition>> entries) {
        RecordingIterator<String, StockPosition> it = new RecordingIterator<>(entries);
        when(keyValueStore().all()).thenReturn(it);
        return it;
    }

    @SuppressWarnings("unchecked")
    private void givenBursts(String customerId, List<KeyValue<Long, CustomerBurst>> entries) {
        ReadOnlyWindowStore<String, CustomerBurst> store = mock(ReadOnlyWindowStore.class);
        when((ReadOnlyWindowStore<String, CustomerBurst>) queries.getQueryableStore(
                eq(FraudDetectionTopology.BURST_STORE), any(QueryableStoreType.class)))
                .thenReturn(store);
        when(store.fetch(eq(customerId), any(Instant.class), any(Instant.class)))
                .thenAnswer(invocation -> new RecordingWindowIterator(entries));
    }

    /** Un iterateur qui retient sa fermeture, le seul moyen de la verifier. */
    private static final class RecordingIterator<K, V> implements KeyValueIterator<K, V> {
        private final Iterator<KeyValue<K, V>> delegate;
        private boolean closed;

        private RecordingIterator(List<KeyValue<K, V>> entries) {
            this.delegate = new ArrayList<>(entries).iterator();
        }

        @Override
        public void close() {
            this.closed = true;
        }

        @Override
        public K peekNextKey() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasNext() {
            return this.delegate.hasNext();
        }

        @Override
        public KeyValue<K, V> next() {
            return this.delegate.next();
        }
    }

    /** Idem, pour un store fenetre : sa cle est le DEBUT de la fenetre, en millisecondes. */
    private static final class RecordingWindowIterator implements WindowStoreIterator<CustomerBurst> {
        private final Iterator<KeyValue<Long, CustomerBurst>> delegate;

        private RecordingWindowIterator(List<KeyValue<Long, CustomerBurst>> entries) {
            this.delegate = new ArrayList<>(entries).iterator();
        }

        @Override
        public void close() {
            // rien a liberer
        }

        @Override
        public Long peekNextKey() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean hasNext() {
            return this.delegate.hasNext();
        }

        @Override
        public KeyValue<Long, CustomerBurst> next() {
            return this.delegate.next();
        }
    }
}
