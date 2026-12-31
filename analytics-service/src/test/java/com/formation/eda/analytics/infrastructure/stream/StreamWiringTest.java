package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.events.Topics;
import org.apache.kafka.streams.kstream.KTable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garde-fous de CONFIGURATION.
 *
 * <p>Une configuration ne se compile pas. Rien d'autre qu'un test ne garde ces quatre faits, et
 * chacun casse en silence : le service demarre, repond {@code UP}, et ne fait pas son travail.
 */
class StreamWiringTest extends com.formation.eda.analytics.OfflineStreamsTest {

    @Autowired
    private ApplicationContext context;

    /**
     * Le nom declare dans {@code spring.cloud.function.definition} designe une vraie fonction.
     *
     * <p>C'est le couplage discret signale dans le javadoc de {@link OrderEventsTopology} :
     * renommer la methode {@code @Bean} ne casse aucune compilation, mais la definition pointe
     * alors dans le vide et plus rien n'est consomme. Ce test fait echouer le build a la place.
     */
    @Test
    void thedeclaredFunctionExists() {
        String definition = context.getEnvironment()
                .getProperty("spring.cloud.function.definition");

        assertThat(definition)
                .as("spring.cloud.function.definition absent : avec plusieurs beans "
                        + "fonctionnels, le binder ne saurait pas lequel brancher")
                .isNotBlank();
        // WHY le point-virgule : il declare des fonctions COTE A COTE. La virgule, elle,
        // les COMPOSE en chaine (f|g) — la sortie de l'une alimentant l'autre. Les deux
        // caracteres demarrent, et seul le second donne une topologie absurde en silence.
        assertThat(definition)
                .as("les fonctions se declarent separees par ';' ; ',' les composerait")
                .doesNotContain(",");

        List<String> functions = List.of(definition.split(";"));
        assertThat(functions)
                .as("les quatre topologies doivent etre declarees")
                .containsExactlyInAnyOrder("orderEventsAnalytics", "stockEnrichment",
                        "fraudDetection", "stockState");

        for (String function : functions) {
            assertThat(context.containsBean(function))
                    .as("spring.cloud.function.definition cite '%s', mais aucun bean ne porte "
                            + "ce nom : la fonction a ete renommee sans la configuration",
                            function)
                    .isTrue();
            // Consumer a une entree, BiConsumer deux : le binder compte les entrees sur ce
            // type (getNumberOfInputs rend iconst_2 pour BiConsumer/BiFunction, verifie par
            // javap). Un troisieme type ici voudrait dire une topologie qui PRODUIT, ce qui
            // demanderait un binding de sortie que personne n'a declare.
            assertThat(context.getBean(function))
                    .isInstanceOfAny(Consumer.class, BiConsumer.class, Function.class);
        }
    }

    /**
     * Le binding d'entree vise le topic metier, par la constante partagee.
     *
     * <p>Une faute de frappe ici ne cree pas de topic fantome — le broker refuse la creation
     * implicite — mais elle fait echouer la consommation, pas le demarrage.
     */
    @Test
    void thebindingReadsTheOrderEventsTopic() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.orderEventsAnalytics-in-0.destination"))
                .isEqualTo(Topics.ORDER_EVENTS);
    }

    /**
     * Le binding de la table d'etats vise le topic COMPACTE, et pas celui des deltas (P9-T10).
     *
     * <p>Les deux destinations ne different que par un mot, et les intervertir ne casserait rien
     * de visible : une table batie sur le topic des deltas rendrait « la derniere reservation
     * vue » presentee comme un stock, et l'agregation de P9-T3 posee sur le topic d'etat
     * additionnerait des etats comme s'ils etaient des mouvements. Deux resultats plausibles et
     * faux, sans une erreur.
     */
    @Test
    void thestateTableReadsTheCompactedTopic() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.stockState-in-0.destination"))
                .isEqualTo(Topics.INVENTORY_STATE)
                .isNotEqualTo(Topics.INVENTORY_EVENTS);
    }

    /**
     * L'entree de la table d'etats est une {@code KTable}, et c'est ce TYPE qui appelle
     * {@code builder.table()} (P9-T10).
     *
     * <p>C'est le seul endroit ou la semantique de la topologie est ecrite : le binding est
     * identique a celui d'un {@code KStream}, et rien dans la configuration ne distingue les deux.
     * Remplacer {@code KTable} par {@code KStream} compile, demarre, et transforme une table
     * d'etats en flux d'evenements — le store cesserait d'etre une derniere-valeur-par-cle, et
     * l'endpoint rendrait autre chose que ce qu'il promet.
     *
     * <p>Le test lit le type GENERIQUE declare par la methode {@code @Bean}, que l'effacement ne
     * touche pas : c'est la seule trace durable du choix.
     */
    @Test
    void thestateTableIsDeclaredAsAKTable() throws NoSuchMethodException {
        Type returnType = StockStateTopology.class.getMethod("stockState").getGenericReturnType();

        assertThat(returnType).isInstanceOf(ParameterizedType.class);
        Type input = ((ParameterizedType) returnType).getActualTypeArguments()[0];
        assertThat(input).isInstanceOf(ParameterizedType.class);
        assertThat(((ParameterizedType) input).getRawType()).isEqualTo(KTable.class);
    }

    /**
     * Chaque fonction a son PROPRE application.id, et ils sont tous distincts.
     *
     * <p>Avec le binder Kafka Streams, chaque fonction devient une instance
     * {@code KafkaStreams} a part entiere. Deux instances qui partagent un
     * {@code application.id} sont deux topologies differentes dans le meme groupe de consumers :
     * le second a s'abonner reecrit la souscription du groupe et le premier perd ses partitions.
     *
     * <p>Paye en P9-T3 : la table de stock agregeait correctement pendant que l'agregation du CA
     * ne recevait plus un seul record. <b>Zero erreur, zero avertissement</b> — le service etait
     * {@code RUNNING}, les deux topologies construites, et seul le groupe trahissait le probleme
     * en ne listant que {@code shop.inventory.events.v1}. Une topologie muette ne se distingue
     * pas d'une topologie sans donnees.
     *
     * <p>Le test derive la liste des fonctions de la definition plutot que de la coder en dur :
     * ajouter une troisieme fonction sans lui donner d'identifiant fera echouer ce test, ce
     * qu'une liste figee ne ferait pas.
     */
    @Test
    void theFunctionsDoNotShareAnApplicationId() {
        List<String> functions = List.of(context.getEnvironment()
                .getProperty("spring.cloud.function.definition", "").split(";"));

        Map<String, String> ids = new LinkedHashMap<>();
        for (String function : functions) {
            String id = context.getEnvironment().getProperty(
                    "spring.cloud.stream.kafka.streams.binder.functions." + function
                            + ".application-id");
            assertThat(id)
                    .as("la fonction '%s' n'a pas d'application.id propre : elle partagerait "
                            + "le groupe d'une autre topologie, qui perdrait ses partitions",
                            function)
                    .isNotBlank();
            ids.put(function, id);
        }

        assertThat(ids.values())
                .as("deux topologies ne peuvent pas partager un application.id : %s", ids)
                .doesNotHaveDuplicates();
    }

    /**
     * P9-T3 : la table de stock lit le topic inventory, et son store porte un nom fige.
     *
     * <p>Le nom du store est celui du changelog ({@code <application.id>-<store>-changelog}) et
     * celui par lequel P9-T6 interrogera la table. Un nom genere par le DSL se decalerait des
     * qu'un operateur est insere en amont, sans qu'une ligne du code ne le dise.
     */
    @Test
    void theStockTableReadsTheInventoryTopic() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.stockEnrichment-in-0.destination"))
                .isEqualTo(Topics.INVENTORY_EVENTS);

        assertThat(StockEnrichmentTopology.STOCK_STORE).isEqualTo("stock-by-sku");
        assertThat(StockEnrichmentTopology.ORDER_LINES_REPARTITION)
                .isEqualTo("order-lines-by-sku");
    }

    /**
     * P9-T4 : l'ORDRE des deux entrees, que rien d'autre ne verifie.
     *
     * <p>Les deux parametres du {@code BiConsumer} sont du meme type,
     * {@code KStream<String, DomainEvent>}. Echanger les deux {@code destination} compile,
     * demarre, et met chaque topic sur le mauvais traitement : les commandes alimenteraient la
     * table de stock — ou leur type ne serait pas replie, donc des positions toutes vides — et
     * les evenements d'inventaire seraient eclates en lignes de commande, ou le {@code filter}
     * sur {@code OrderPlaced} les jetterait tous. Resultat : deux traitements parfaitement
     * silencieux et entierement vides.
     */
    @Test
    void theTwoInputsAreNotSwapped() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.stockEnrichment-in-0.destination"))
                .as("-in-0 est le premier parametre : il ALIMENTE la table")
                .isEqualTo(Topics.INVENTORY_EVENTS);

        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.stockEnrichment-in-1.destination"))
                .as("-in-1 est le second : il est ENRICHI par la table")
                .isEqualTo(Topics.ORDER_EVENTS);
    }

    /**
     * Le serde de valeur est celui qui AIGUILLE sur le type.
     *
     * <p>Y substituer {@code KafkaJsonSchemaSerde} compile, demarre, et marche tant que le topic
     * ne porte qu'un type. Le jour ou il en porte deux — c'est deja le cas depuis la phase 6 —
     * un evenement valide leve et se fait passer pour une panne (CLAUDE.md §5). Le test fige
     * donc la classe, pas seulement la presence d'un serde.
     */
    @Test
    void thevalueSerdeRoutesOnEventType() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.kafka.streams.binder.configuration.default.value.serde"))
                .isEqualTo(DomainEventSerde.class.getName());
    }

    /**
     * Le temps des fenetres est le temps d'EVENEMENT.
     *
     * <p>Sans cette propriete, Streams prend le timestamp du record — l'heure de publication —
     * et personne ne s'en apercoit : les agregats restent plausibles, seulement decales, et un
     * rejeu complet les ecrase tous dans la fenetre courante. Un resultat qui depend de l'heure
     * a laquelle on a relance le service n'est pas verifiable.
     */
    @Test
    void thewindowsUseEventTime() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.kafka.streams.binder.configuration"
                        + ".default.timestamp.extractor"))
                .isEqualTo(OccurredAtExtractor.class.getName());
    }

    /**
     * Le store des fenetres porte un nom FIGE.
     *
     * <p>Un state store sans nom explicite est nomme par sa position dans le graphe. Inserer un
     * operateur en amont renommerait donc le store et son changelog : l'etat accumule devient
     * inatteignable, en silence, et l'agregation repart de zero sans qu'une ligne d'erreur ne le
     * dise. Idem pour le topic de repartition, nomme par {@code Grouped.with(...)}.
     */
    @Test
    void thestateStoreKeepsItsName() {
        assertThat(OrderEventsTopology.REVENUE_STORE).isEqualTo("revenue-by-currency-5m");
    }

    /**
     * Le service est lie au loopback (CLAUDE.md §1).
     *
     * <p>Il a ete le seul des six a ne pas l'etre, parce qu'il n'avait aucun endpoint quand la
     * regle a ete posee. Un module sans endpoint ne se remarque pas dans une revue : d'ou ce
     * test, qui tiendra quand P9-T6 exposera les Interactive Queries.
     */
    @Test
    void theserverStaysOnLoopback() {
        assertThat(context.getEnvironment().getProperty("server.address"))
                .isEqualTo("127.0.0.1");
    }
    /**
     * P9-T5 : la premiere topologie du depot qui PRODUIT.
     *
     * <p>Les trois precedentes finissaient en {@code peek}, dans un journal. Une sortie se
     * declare par un binding {@code -out-0}, et rien d'autre ne la signale : une
     * {@code Function} dont la sortie n'est pas liee construit sa topologie, tourne, et jette
     * ses records sans un mot.
     */
    @Test
    @DisplayName("la detection de fraude lit les commandes et ecrit les suspicions")
    void theFraudDetectionHasAnOutputBinding() {
        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.fraudDetection-in-0.destination"))
                .isEqualTo(Topics.ORDER_EVENTS);

        assertThat(context.getEnvironment().getProperty(
                "spring.cloud.stream.bindings.fraudDetection-out-0.destination"))
                .as("sans ce binding la fonction tourne et jette ses alertes en silence")
                .isEqualTo(Topics.FRAUD_EVENTS);
    }

    /**
     * Le seuil est dans la configuration, donc rien ne le compile : seul un test le garde.
     *
     * <p>Et il doit valoir au moins 2 — un seuil de 1 ferait une alerte par commande, donc du
     * bruit pur, et un seuil de 0 une alerte sans commande.
     */
    @Test
    @DisplayName("le seuil de rafale est configure et vaut au moins 2")
    void theFraudThresholdIsConfigured() {
        Integer threshold = context.getEnvironment()
                .getProperty("eda.analytics.fraud.threshold", Integer.class);

        assertThat(threshold).isNotNull().isGreaterThanOrEqualTo(2);
    }

    /**
     * P12-T2 : les topics INTERNES de Kafka Streams sont compactes, et personne ne les reglait.
     *
     * <p>Les deux topics metier compactes du depot recoivent {@code segment.ms} et
     * {@code min.cleanable.dirty.ratio} de leur script d'amorcage. Les changelogs, non : Streams
     * les cree lui-meme, par l'AdminClient, et ils heritaient donc des defauts du broker —
     * {@code segment.ms} a 7 jours, ratio a 0,5. Or <b>un segment actif n'est jamais
     * compacte</b> : mesure en P12-T2, le changelog de la KTable d'etat n'avait qu'un seul
     * segment, l'actif, donc etait incompactable par construction, et n'apparaissait meme pas
     * dans {@code cleaner-offset-checkpoint}. La moitie « KTable » de la compaction n'existait
     * pas, et aucun symptome ne la reclamait : un changelog qui ne se compacte pas se lit tres
     * bien, il grossit seulement, et le rejeu qui le relit devient de plus en plus long.
     *
     * <p>Le prefixe {@code topic.} est {@code StreamsConfig.TOPIC_PREFIX}, verifie au bytecode.
     * Rien ne le valide a l'execution : une faute de frappe dans la cle serait simplement
     * ignoree, comme l'ont ete les deux reglages permutes du profil {@code cloud-stream} de
     * {@code notification-service} pendant trois phases.
     */
    @Test
    @DisplayName("les topics internes de Streams sont reglables, donc compactables")
    void theStreamsInternalTopicsAreConfiguredForCompaction() {
        String prefix = "spring.cloud.stream.kafka.streams.binder.configuration.topic.";

        Long segmentMs = context.getEnvironment()
                .getProperty(prefix + "segment.ms", Long.class);
        Double dirtyRatio = context.getEnvironment()
                .getProperty(prefix + "min.cleanable.dirty.ratio", Double.class);

        assertThat(segmentMs).as("sans segment.ms, un changelog de labo garde un seul segment, "
                        + "l'actif, que le nettoyeur ne touche jamais")
                .isNotNull()
                // Borne haute : le defaut du broker est 7 jours (604 800 000 ms), et le laisser
                // revient a ne rien poser. Borne basse : un segment par minute borne mal le
                // nombre de fichiers d'un changelog de fenetre, dont la retention calculee
                // atteint 31 jours (P9-T7).
                .isBetween(60_000L, 3_600_000L);

        assertThat(dirtyRatio).as("le defaut de 0,5 attend que la moitie du log soit sale, ce "
                        + "qui n'arrive pas sur quelques dizaines de records")
                .isNotNull()
                .isLessThanOrEqualTo(0.2d);
    }
}
