package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.kafka.observability.LogSafe;
import com.formation.eda.analytics.domain.StockLevel;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockStateChanged;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Consumer;

/**
 * P9-T10 — la table d'etats du stock, lue par {@code builder.table()} depuis un topic compacte.
 *
 * <p><b>Le pendant de P9-T3, et le contraste est tout l'objet de la tache.</b>
 * {@link StockEnrichmentTopology} replie les <b>deltas</b> de {@code shop.inventory.events.v1} par
 * une agregation, parce que ce topic ne porte aucune ligne de base : son resultat est un mouvement
 * NET, jamais un stock. Ici le topic porte des <b>etats</b>, et chaque record remplace le
 * precedent pour sa cle — il n'y a rien a replier, et le resultat est un stock <b>absolu</b>.
 *
 * <table border="1">
 *   <caption>Les deux lectures du meme domaine</caption>
 *   <tr><th></th><th>P9-T3, agregation de deltas</th><th>P9-T10, table d'etats</th></tr>
 *   <tr><td>topic lu</td><td>{@code shop.inventory.events.v1}</td>
 *       <td>{@code shop.inventory.state.v1}</td></tr>
 *   <tr><td>nettoyage</td><td>{@code delete}, 7 jours</td><td>{@code compact}</td></tr>
 *   <tr><td>operateur</td><td>{@code groupByKey().aggregate()}</td><td>{@code builder.table()}</td></tr>
 *   <tr><td>semantique</td><td>combine la valeur a l'ancienne</td><td><b>remplace</b> l'ancienne</td></tr>
 *   <tr><td>resultat</td><td>un net, qui peut passer sous zero</td><td>un stock, qui ne le peut pas</td></tr>
 *   <tr><td>cout cote producteur</td><td>aucun : les deltas existaient deja</td>
 *       <td>un evenement de plus par mouvement, et un amorcage</td></tr>
 * </table>
 *
 * <p><b>Pourquoi {@code builder.table()} est ici legitime et ne l'etait pas en P9-T3.</b> La
 * semantique de remplacement n'a de sens que pour un etat : appliquee a des deltas, elle ne
 * rendrait pas un stock mais la derniere reservation vue. Et elle suppose un topic compacte, faute
 * de quoi la cle finit par disparaitre du log et la table perd l'article. Les deux conditions
 * tiennent ici, et <b>uniquement</b> parce que {@code inventory-service} publie un vrai etat
 * depuis P9-T10.
 *
 * <p><b>Une table ne connait que les cles dont elle a vu passer un record.</b> Un article qui n'a
 * pas bouge depuis la creation du topic est donc absent de cette table, alors que la base le
 * connait depuis toujours — d'ou l'amorcage
 * ({@code POST /lab/inventory/state/snapshot} cote {@code inventory-service}), qui fait partie du
 * pattern et non de l'outillage.
 *
 * <p><b>Ce que le binder fait de ce {@code Consumer<KTable<...>>}.</b> Declarer l'entree comme une
 * {@code KTable} et non un {@code KStream} suffit : c'est le binder qui appelle
 * {@code builder.table()}. Rien d'autre ne le signale dans la configuration — le binding est
 * identique — donc changer le type de ce parametre change la semantique de toute la topologie
 * sans qu'une ligne d'{@code application.yml} ne bouge.
 */
@Configuration
public class StockStateTopology {

    /**
     * Nom du store de la table d'etats, et donc de son changelog.
     *
     * <p>Distinct de {@link StockEnrichmentTopology#STOCK_STORE} <b>par obligation</b> et non par
     * gout : {@code InteractiveQueryService} choisit son instance {@code KafkaStreams} par le nom
     * du thread et, depuis un thread HTTP, ne s'en sort que par un repli qui balaie toutes les
     * instances a la recherche du store. Deux topologies qui nommeraient un store pareillement
     * rendraient ce repli ambigu (CLAUDE.md §5).
     */
    public static final String STOCK_STATE_STORE = "stock-state-by-sku";

    private static final Logger log = LoggerFactory.getLogger(StockStateTopology.class);

    /**
     * @param states {@code -in-0}, {@code shop.inventory.state.v1}, lu comme une table
     */
    @Bean
    public Consumer<KTable<String, DomainEvent>> stockState() {
        return states -> {
            // WHY ce passage par un flux avant de rematerialiser une table, et non un
            // KTable.filter(...).mapValues(...) qui serait plus court :
            //
            // KTable.filter EMET UNE PIERRE TOMBALE pour la cle dont le predicat rend faux. Ce
            // n'est pas « ignorer le record », c'est « supprimer la cle » — soit exactement le
            // defaut que la garde de type pretendait empecher. Mesure (StockStateTopologyTest) :
            // un StockReserved pose sur ce topic faisait disparaitre le stock de l'article, et
            // seul le NullPointerException du peek l'a revele, en ProcessorStateException « Failed
            // to flush cache of store » — un message qui ne nomme ni le filtre ni la suppression.
            //
            // Sur un KStream, un record ecarte est simplement ecarte : aucune suppression a
            // propager. La table est ensuite rebatie par toTable, qui garde la meme semantique de
            // remplacement.
            KTable<String, StockLevel> levels = states
                    .toStream()
                    .filter(this::isState)
                    .mapValues(StockStateTopology::toLevel)
                    .toTable(Materialized.<String, StockLevel, KeyValueStore<Bytes, byte[]>>as(
                                    STOCK_STATE_STORE)
                            .withKeySerde(Serdes.String())
                            .withValueSerde(new StockLevelSerde()));

            // WHY LogSafe sur le SKU : c'est la CLE du record, qu'aucun JSON Schema ne valide — un
            // schema porte sur la valeur — et qu'un amorcage recopie telle quelle depuis la base.
            levels.toStream().peek((sku, level) -> {
                if (level == null) {
                    log.warn("[STOCK-ETAT] pierre tombale sur {} : l'article sort de la table",
                            LogSafe.oneLine(sku));
                    return;
                }
                log.info("[STOCK-ETAT] {} disponible={} reserve={} total={} observe_a={}",
                        LogSafe.oneLine(sku), level.available(), level.reserved(), level.onHand(),
                        level.observedAt());
            });
        };
    }

    /**
     * Convertit l'evenement en stock absolu, en laissant passer les pierres tombales.
     *
     * <p>{@code KStream.mapValues} appelle le convertisseur <b>y compris sur une valeur nulle</b>
     * — contrairement a {@code KTable.filter}, qui ne consulte pas son predicat dans ce cas
     * (verifie au bytecode, {@code KTableFilter.computeValue} teste {@code ifnull} d'abord). Rendre
     * {@code null} ici est donc volontaire : la suppression se propage jusqu'a la table, ou elle
     * retire la cle.
     */
    private static StockLevel toLevel(DomainEvent event) {
        return event == null ? null : StockLevel.of((StockStateChanged) event);
    }

    /**
     * Un type inattendu sur ce topic est journalise et ecarte.
     *
     * <p><b>Ce filtre s'applique a un FLUX, pas a la table</b>, et la nuance est tout sauf
     * cosmetique : {@code KTable.filter} aurait emis une pierre tombale pour la cle ecartee, donc
     * supprime le stock de l'article (voir le commentaire du bean). Sur un flux, un record ecarte
     * est simplement ecarte.
     *
     * <p><b>Une valeur nulle passe</b>, et c'est volontaire : c'est une pierre tombale du topic
     * compacte, donc une suppression deliberee qui doit atteindre la table. {@code KStream.filter}
     * consulte son predicat meme sur une valeur nulle, contrairement a {@code KTable.filter} — ce
     * qui oblige a traiter le cas ici plutot que de s'en remettre au framework. Ce depot ne publie
     * aucune pierre tombale sur ce topic ; un article retire du catalogue reste a decider.
     *
     * <p><b>WHY journaliser au lieu de lever.</b> Lever bloquerait la partition pour un evenement
     * qui ne concerne pas cette table, et le depot a deja paye qu'un evenement valide parti en DLT
     * « se fait passer pour une panne ». Mais le passer en silence serait pire a l'envers :
     * ajouter un type a un topic ne touche aucune ligne du code de ses consumers, donc rien ne
     * signalerait que cette table a cesse d'etre complete.
     */
    private boolean isState(String sku, DomainEvent event) {
        if (event == null || event instanceof StockStateChanged) {
            return true;
        }
        log.warn("[STOCK-ETAT] type inattendu sur le topic d'etat pour {} : {}. Le stock de cet "
                        + "article n'est plus a jour tant que ce type n'est pas traite ici.",
                LogSafe.oneLine(sku), LogSafe.oneLine(event.envelope().eventType()));
        return false;
    }
}
