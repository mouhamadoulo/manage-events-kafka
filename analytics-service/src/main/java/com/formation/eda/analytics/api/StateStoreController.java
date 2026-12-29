package com.formation.eda.analytics.api;

import com.formation.eda.analytics.domain.CustomerBurst;
import com.formation.eda.analytics.domain.StockLevel;
import com.formation.eda.analytics.domain.StockPosition;
import com.formation.eda.analytics.infrastructure.stream.FraudDetectionTopology;
import com.formation.eda.analytics.infrastructure.stream.LogSafe;
import com.formation.eda.analytics.infrastructure.stream.StockEnrichmentTopology;
import com.formation.eda.analytics.infrastructure.stream.StockStateTopology;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.errors.UnknownStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Interactive Queries : lire l'etat des topologies sans passer par un topic.
 *
 * <p>Un state store de Kafka Streams n'est pas seulement un detail d'implementation de
 * l'agregation : il est <b>interrogeable</b>, et c'est ce qui permet de repondre a une question
 * ponctuelle (« ou en est le stock de ce SKU ? ») sans republier l'etat, sans base de lecture, et
 * sans attendre le prochain evenement. Le prix a payer tient en trois points, chacun capable de
 * rendre une reponse fausse plutot qu'absente.
 *
 * <p><b>1. La reponse ne vaut que pour les partitions LOCALES.</b> Une instance ne detient que les
 * cles de ses propres partitions. Avec plusieurs instances, interroger le store sans aiguiller
 * rend <b>404 pour une cle qui existe</b>, hebergee ailleurs — un mensonge, pas une absence. Le
 * laboratoire ne lance qu'une instance, donc le cas ne se produit pas ici, mais le remede n'est
 * pas facultatif en production : {@code InteractiveQueryService.getKeyQueryMetadata(...)} donne
 * l'hote qui detient la cle, et c'est a l'application de l'appeler (un RPC a sa charge).
 *
 * <p><b>2. Le store est en memoire sur ce poste.</b> RocksDB ne se charge pas en Windows ARM64
 * (CLAUDE.md §5), donc l'etat disparait a chaque redemarrage et se reconstruit depuis le
 * changelog. Une requete juste apres un demarrage peut donc rendre un etat partiel, et elle le
 * fait <b>sans rien signaler</b> : le store est deja interrogeable pendant la restauration.
 *
 * <p><b>3. Les iterateurs tiennent des ressources.</b> {@code all()} et {@code fetch()} rendent un
 * iterateur a fermer ; l'oublier fuit, en memoire ici et en descripteurs avec RocksDB. D'ou le
 * {@code try}-with-resources systematique.
 *
 * <p><b>Securite.</b> Ces endpoints exposent des donnees metier — positions de stock, rafales
 * nominatives — <b>sans authentification</b>. C'est le regime de tout le laboratoire jusqu'a la
 * phase 12, et c'est precisement pourquoi {@code server.address} est lie au loopback
 * (CLAUDE.md §1) : sans ce bind, n'importe quelle machine du reseau local les lirait.
 */
@RestController
@RequestMapping("/stores")
public class StateStoreController {

    private static final Logger log = LoggerFactory.getLogger(StateStoreController.class);

    /** Fenetre de recherche par defaut pour les rafales, quand l'appelant n'en donne pas. */
    private static final Duration DEFAULT_LOOKBACK = Duration.ofHours(1);

    private final InteractiveQueryService queries;

    public StateStoreController(InteractiveQueryService queries) {
        this.queries = queries;
    }

    /**
     * Toutes les positions de stock connues, triees par SKU.
     *
     * @return la table complete telle que la KTable la porte
     */
    @GetMapping("/stock")
    public List<StockPosition> allStock() {
        // WHY: try-with-resources, et pas un flux paresseux rendu a Spring. Serialiser depuis un
        // iterateur ouvert laisserait sa fermeture a la couche HTTP, donc a la bonne volonte du
        // convertisseur de messages.
        try (KeyValueIterator<String, StockPosition> it = stockStore().all()) {
            List<StockPosition> positions = new ArrayList<>();
            while (it.hasNext()) {
                positions.add(it.next().value);
            }
            positions.sort(Comparator.comparing(StockPosition::sku));
            return positions;
        }
    }

    /**
     * La position de stock d'un SKU.
     *
     * @param sku le SKU cherche
     * @return sa position
     * @throws ResponseStatusException 404 si la KTable n'a jamais rien vu pour ce SKU
     */
    @GetMapping("/stock/{sku}")
    public StockPosition stockBySku(@PathVariable String sku) {
        StockPosition position = stockStore().get(sku);
        if (position == null) {
            // WHY: LogSafe, parce que le SKU vient de l'URL et finit dans une ligne de journal —
            // meme traitement qu'un SKU venu d'un evenement (cf. LogSafe).
            log.debug("[STORE] aucune position pour le SKU {}", LogSafe.oneLine(sku));
            throw new ResponseStatusException(HttpStatus.NOT_FOUND,
                    "aucune position de stock pour ce SKU");
        }
        return position;
    }

    /**
     * Le stock ABSOLU de tous les articles connus de la table d'etats, trie par SKU (P9-T10).
     *
     * <p>A lire en regard de {@link #allStock()}, qui rend la meme matiere vue autrement : ici le
     * stock tel que la base l'a decide, la-bas le mouvement net replie depuis les deltas. Les deux
     * endpoints ensemble sont la comparaison que la tache cherchait — et le second ne peut pas
     * rendre un stock, faute de ligne de base dans son topic.
     *
     * <p>Un article absent de cette liste n'a pas un stock nul : il a un stock <b>inconnu</b> de la
     * table, faute d'etat jamais publie pour lui. L'amorcage
     * ({@code POST /lab/inventory/state/snapshot}) existe pour cela.
     *
     * @return la table complete telle que {@code builder.table()} la porte
     */
    @GetMapping("/stock-state")
    public List<StockLevel> allStockState() {
        try (KeyValueIterator<String, StockLevel> it = stockStateStore().all()) {
            List<StockLevel> levels = new ArrayList<>();
            while (it.hasNext()) {
                levels.add(it.next().value);
            }
            levels.sort(Comparator.comparing(StockLevel::sku));
            return levels;
        }
    }

    /**
     * Le stock absolu d'un SKU (P9-T10).
     *
     * @param sku le SKU cherche
     * @return son stock, disponible et reserve
     * @throws ResponseStatusException 404 si aucun etat n'a jamais ete publie pour ce SKU
     */
    @GetMapping("/stock-state/{sku}")
    public StockLevel stockStateBySku(@PathVariable String sku) {
        StockLevel level = stockStateStore().get(sku);
        if (level == null) {
            log.debug("[STORE] aucun etat de stock pour le SKU {}", LogSafe.oneLine(sku));
            // 404 et non un stock a zero : « jamais publie » et « epuise » sont deux faits
            // differents, et les confondre affirmerait une rupture jamais observee.
            throw new ResponseStatusException(HttpStatus.NOT_FOUND,
                    "aucun etat de stock publie pour ce SKU");
        }
        return level;
    }

    /**
     * Les fenetres de rafale d'un client, de la plus ancienne a la plus recente.
     *
     * <p>Le store est <b>fenetre</b> : une meme cle y porte autant d'entrees que de fenetres, et
     * {@code fetch} borne la recherche sur le DEBUT des fenetres. La liste peut donc etre vide
     * sans que le client soit inconnu — il n'a simplement rien fait dans l'intervalle demande, ce
     * qui se distingue mal d'un client absent : d'ou une liste vide en 200, et non un 404.
     *
     * @param customerId le client interroge
     * @param lookback   la profondeur de recherche, au format ISO-8601 (defaut {@code PT1H})
     * @return ses fenetres, eventuellement vide
     */
    @GetMapping("/bursts/{customerId}")
    public List<BurstWindowView> burstsByCustomer(@PathVariable String customerId,
            @RequestParam(required = false) Duration lookback) {
        Duration depth = lookback != null ? lookback : DEFAULT_LOOKBACK;
        if (depth.isNegative() || depth.isZero()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "lookback doit etre une duree positive, recu : " + depth);
        }
        Instant to = Instant.now();
        Instant from = to.minus(depth);

        ReadOnlyWindowStore<String, CustomerBurst> store = queries.getQueryableStore(
                FraudDetectionTopology.BURST_STORE, QueryableStoreTypes.windowStore());
        try (WindowStoreIterator<CustomerBurst> it = store.fetch(customerId, from, to)) {
            List<BurstWindowView> windows = new ArrayList<>();
            while (it.hasNext()) {
                // WHY: la cle d'un WindowStoreIterator est le DEBUT de la fenetre, en
                // millisecondes — pas la cle metier, qui est celle qu'on a passee a fetch().
                KeyValue<Long, CustomerBurst> entry = it.next();
                windows.add(BurstWindowView.of(entry.value, Instant.ofEpochMilli(entry.key),
                        FraudDetectionTopology.WINDOW_SIZE));
            }
            return windows;
        }
    }

    private ReadOnlyKeyValueStore<String, StockPosition> stockStore() {
        return queries.getQueryableStore(StockEnrichmentTopology.STOCK_STORE,
                QueryableStoreTypes.keyValueStore());
    }

    private ReadOnlyKeyValueStore<String, StockLevel> stockStateStore() {
        return queries.getQueryableStore(StockStateTopology.STOCK_STATE_STORE,
                QueryableStoreTypes.keyValueStore());
    }

    /**
     * Un nom de store inconnu est un defaut de CABLAGE, pas une indisponibilite.
     *
     * <p>{@link UnknownStateStoreException} <b>herite de</b> {@link InvalidStateStoreException} :
     * sans ce handler, un nom de store errone tomberait dans le 503 ci-dessous et se presenterait
     * comme un etat transitoire, donc comme quelque chose qui finira par passer. Il ne passera
     * jamais. Spring choisissant le handler le plus specifique, les deux coexistent.
     *
     * @param ex l'exception levee
     * @return 500, avec le nom du store en cause
     */
    @ExceptionHandler(UnknownStateStoreException.class)
    public ResponseEntity<Map<String, String>> unknownStore(UnknownStateStoreException ex) {
        log.error("[STORE] store inconnu — defaut de cablage", ex);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("error", "store inconnu", "detail", String.valueOf(ex.getMessage())));
    }

    /**
     * Un store pas encore interrogeable est une indisponibilite TEMPORAIRE.
     *
     * <p>Arrive pendant un rebalancement, pendant la restauration depuis le changelog, ou tant
     * que le moteur n'est pas {@code RUNNING}. Rendre 500 ferait conclure a une panne ; 503 plus
     * {@code Retry-After} dit ce qui est vrai : revenez.
     *
     * @param ex l'exception levee
     * @return 503
     */
    @ExceptionHandler(InvalidStateStoreException.class)
    public ResponseEntity<Map<String, String>> storeNotReady(InvalidStateStoreException ex) {
        log.warn("[STORE] store pas encore interrogeable : {}", ex.getMessage());
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "1")
                .body(Map.of("error", "state store pas encore interrogeable",
                        "detail", String.valueOf(ex.getMessage())));
    }
}
