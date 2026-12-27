package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.StockPosition;
import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.function.Consumer;

/**
 * P9-T3 — KTable des positions de stock par SKU, repliee depuis
 * {@code shop.inventory.events.v1}.
 *
 * <p><b>La KTable, c'est le resultat de l'agregation, pas une lecture de topic.</b>
 * {@code groupByKey().aggregate()} rend un {@code KTable<String, StockPosition>}, materialise
 * dans un state store dont le changelog est, lui, un topic reellement <b>compacte</b> — cree et
 * gere par Kafka Streams. On a donc bien une KTable et de la compaction, sans que le topic
 * source ait besoin d'etre compacte.
 *
 * <p><b>Pourquoi pas {@code builder.table("shop.inventory.events.v1")}.</b> Deux raisons, et
 * chacune suffirait. D'abord ce topic est en {@code cleanup.policy=delete} (verifie au broker en
 * P9-T3 ; seul {@code shop.order.store.v1} est compacte dans ce depot), alors que
 * {@code table()} suppose un changelog compacte, sous peine de perdre des cles a la premiere
 * purge. Ensuite et surtout, {@code table()} a une semantique de <b>remplacement</b> — derniere
 * valeur par cle — qui n'a de sens que pour un <b>etat</b>. Les trois evenements d'ici sont des
 * <b>deltas</b> : {@code StockReserved} dit « 3 ont ete reserves », jamais « il en reste 3 ».
 * Les remplacer l'un par l'autre ne donnerait pas un stock, mais la derniere reservation vue.
 * Compacter ce topic serait d'ailleurs destructeur pour la meme raison.
 *
 * <p><b>{@code groupByKey} et non {@code groupBy} : aucune repartition.</b> Le topic est deja
 * partitionne par SKU (CLAUDE.md §2), qui est precisement la cle de l'agregat. Le contraste avec
 * P9-T2 est net : l'agregation du CA regroupait par <b>devise</b>, une cle que le topic ne porte
 * pas, d'ou un {@code map} puis un topic de repartition — et c'est cette repartition qui avait
 * desordonne les horodatages au rejeu. Ici, rien de tout cela : pas de {@code map}, pas de
 * nouvelle cle, pas de topic intermediaire. Un seul store, un seul changelog.
 *
 * <p><b>Ce que cette table ne dit pas.</b> Le mouvement net, pas le stock absolu : voir
 * {@link StockPosition}, qui porte le detail et la raison pour laquelle le net n'est pas borne a
 * zero.
 */
@Configuration
public class InventoryStockTopology {

    /**
     * Nom du state store, et donc du changelog
     * ({@code <application.id>-<store>-changelog}).
     *
     * <p>Nomme explicitement, comme le {@code Grouped} de P9-T2 : un nom positionnel genere par
     * le DSL se decale des qu'on insere un operateur en amont, et le store change alors de nom
     * sans qu'une ligne le dise. P9-T6 ira l'interroger par ce nom.
     */
    public static final String STOCK_STORE = "stock-by-sku";

    private static final Logger log = LoggerFactory.getLogger(InventoryStockTopology.class);

    @Bean
    public Consumer<KStream<String, DomainEvent>> inventoryStockTable() {
        return stream -> stream
                .groupByKey(Grouped.with("stock-by-sku-group", Serdes.String(),
                        new DomainEventSerde()))
                .aggregate(
                        StockPosition::empty,
                        (sku, event, position) -> fold(position.forSku(sku), event),
                        Materialized.<String, StockPosition, KeyValueStore<Bytes, byte[]>>as(
                                        STOCK_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new StockPositionSerde()))
                .toStream()
                .peek((sku, position) -> log.info(
                        "[STOCK] {} net={} reservations={} liberations={} refus={} "
                                + "dernier_dispo_connu={} a={}",
                        sku, position.reservedNet(), position.reservations(),
                        position.releases(), position.refusals(),
                        position.lastKnownAvailable(), position.lastEventAt()));
    }

    /**
     * Replie un evenement dans la position.
     *
     * <p><b>Un type inconnu est journalise, pas fatal.</b> Lever bloquerait la partition pour un
     * evenement qui ne concerne pas cette table, et la saga a deja montre qu'un evenement
     * parfaitement valide parti en DLT « se fait passer pour une panne » (CLAUDE.md §5). Mais le
     * passer en silence serait pire a l'envers : ajouter un type a un topic ne touche aucune
     * ligne du code de ses consumers, donc rien ne signalerait que cette table a cesse d'etre
     * complete. Un WARN est le seul endroit ou cela peut se voir.
     */
    private StockPosition fold(StockPosition position, DomainEvent event) {
        return switch (event) {
            case StockReserved e ->
                    position.reserved(e.quantity(), e.envelope().occurredAt());
            case StockReleased e ->
                    position.released(e.quantity(), e.envelope().occurredAt());
            case StockUnavailable e ->
                    position.refused(e.requested(), e.available(), e.envelope().occurredAt());
            default -> {
                log.warn("[STOCK] type non replie sur {} : {}. La position de ce SKU n'est plus "
                                + "complete tant que ce type n'est pas traite ici.",
                        position.sku(), event.envelope().eventType());
                yield position;
            }
        };
    }
}
