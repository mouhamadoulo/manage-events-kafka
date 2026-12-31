package com.formation.eda.events;

/**
 * Noms de topics, en un seul endroit.
 *
 * <p>WHY: {@code auto.create.topics.enable=false} sur le broker (cf. docker-compose).
 * Une faute de frappe dans un nom de topic ne cree donc pas un topic fantome a une
 * partition : elle fait echouer la publication. Des constantes partagees evitent que
 * producer et consumer divergent d'un caractere.
 *
 * <p>Convention : {@code <domaine>.<agregat>.<type>.v<version>} (CLAUDE.md §2). Le suffixe
 * de version fait partie du nom : une evolution incompatible donnera un {@code .v2}
 * publie en parallele, pas une rupture en place.
 */
public final class Topics {

    public static final String ORDER_EVENTS = "shop.order.events.v1";

    /**
     * Les <b>snapshots</b> d'agregat Order, <b>compactes</b> — et non le journal
     * d'evenements, que le tableau de CLAUDE.md §2 a longtemps appele « event store ».
     *
     * <p>WHY ce n'est pas un journal. La compaction ne garde que la <b>derniere</b> valeur
     * par cle. Mesure en P12-T2 sur les 228 evenements de la base de developpement, clees
     * par {@code orderId} : il en reste 114 apres compaction, et les 114 survivants sont
     * tous des {@code OrderCancelled}. Chaque {@code OrderPlaced} — l'evenement qui porte
     * les lignes, le client et le montant — a disparu, donc plus aucun agregat n'est
     * reconstructible. La perte n'est pas de la moitie « au hasard » : c'est exactement
     * tout ce dont l'etat courant se deduit.
     *
     * <p>Le journal vit donc en base ({@code order_events}, cle primaire
     * {@code (aggregate_id, sequence)}), ou l'arbitre est le <b>couple</b> et non l'agregat.
     * Un journal sur Kafka demanderait la meme chose : une cle composite, et alors la
     * compaction ne retirerait plus rien, ce qui revient a ne pas compacter.
     *
     * <p>Ce topic est <b>vide</b> : aucun producteur, aucun consumer. Il attend une
     * publication de snapshots, dont la cle serait le seul {@code orderId} — et pour
     * laquelle la compaction est alors la politique juste.
     */
    public static final String ORDER_STORE = "shop.order.store.v1";
    public static final String PAYMENT_EVENTS = "shop.payment.events.v1";
    public static final String INVENTORY_EVENTS = "shop.inventory.events.v1";
    public static final String SHIPPING_EVENTS = "shop.shipping.events.v1";

    /**
     * L'etat du stock par article, <b>compacte</b> (P9-T10).
     *
     * <p>WHY un second topic pour le meme domaine. {@link #INVENTORY_EVENTS} porte des
     * <b>deltas</b> — « 3 ont ete reserves » — en retention par duree ; celui-ci porte des
     * <b>etats</b> — « il en reste 3 » — en compaction. Ce ne sont pas deux vues du meme fait
     * mais deux genres de fait, et c'est pour cela qu'ils ne peuvent pas partager un topic : la
     * compaction efface les records intermediaires d'une cle, ce qui est exactement ce qu'il faut
     * pour un etat et ce qui fausse la somme d'une suite de deltas.
     *
     * <p>Cle = {@code sku}, qui est ici la cle de <b>compaction</b> autant que de partition. Ce
     * topic n'a <b>pas</b> d'etages de retry ni de DLT : personne n'y reagit, il se lit comme une
     * table.
     */
    public static final String INVENTORY_STATE = "shop.inventory.state.v1";

    /**
     * Topics derives de {@link #ORDER_EVENTS}, en constantes de compilation.
     *
     * <p>WHY des constantes et non {@link #retry(String, int)} : l'attribut {@code topics}
     * d'un {@code @KafkaListener} doit etre une expression constante. Un appel de methode n'en
     * est pas une.
     */
    public static final String ORDER_EVENTS_RETRY_1 = ORDER_EVENTS + ".retry-1";
    public static final String ORDER_EVENTS_RETRY_2 = ORDER_EVENTS + ".retry-2";
    public static final String ORDER_EVENTS_DLT = ORDER_EVENTS + ".dlt";

    /**
     * Topics derives de {@link #PAYMENT_EVENTS}, pour les memes raisons.
     *
     * <p>Ils naissent en P6-T3 : {@code inventory-service} est le premier service a consommer le
     * topic de paiement, donc le premier a avoir besoin de ses etages de retry. Un etage sans
     * listener est un topic ou les echecs s'accumulent sans que personne ne les relise.
     */
    public static final String PAYMENT_EVENTS_RETRY_1 = PAYMENT_EVENTS + ".retry-1";
    public static final String PAYMENT_EVENTS_RETRY_2 = PAYMENT_EVENTS + ".retry-2";
    public static final String PAYMENT_EVENTS_DLT = PAYMENT_EVENTS + ".dlt";

    /**
     * Topics derives de {@link #INVENTORY_EVENTS}, pour les memes raisons.
     *
     * <p>Ils naissent en P6-T4 : {@code shipping-service} est le premier service a consommer les
     * evenements de stock, et il en consomme n par commande — c'est precisement par ces etages que
     * passe l'attente du dernier article.
     */
    public static final String INVENTORY_EVENTS_RETRY_1 = INVENTORY_EVENTS + ".retry-1";
    public static final String INVENTORY_EVENTS_RETRY_2 = INVENTORY_EVENTS + ".retry-2";
    public static final String INVENTORY_EVENTS_DLT = INVENTORY_EVENTS + ".dlt";

    /**
     * Topics derives de {@link #SHIPPING_EVENTS}, pour les memes raisons.
     *
     * <p>Ils naissent en P6-T5 : {@code order-service} est le premier service a consommer les
     * evenements d'expedition, et c'est le dernier maillon de la saga — un {@code ShipmentCreated}
     * perdu laisserait une commande en {@code PENDING_SHIPMENT} alors que le colis existe, sans
     * que rien ni personne ne vienne la debloquer.
     */
    public static final String SHIPPING_EVENTS_RETRY_1 = SHIPPING_EVENTS + ".retry-1";
    public static final String SHIPPING_EVENTS_RETRY_2 = SHIPPING_EVENTS + ".retry-2";
    public static final String SHIPPING_EVENTS_DLT = SHIPPING_EVENTS + ".dlt";

    /**
     * Topic du laboratoire des transactions (phase 7). <b>Aucun evenement metier ne passe par la.</b>
     *
     * <p>WHY un topic a part pour l'experience P7-T4 : elle consiste a ecrire des records puis a
     * ABANDONNER la transaction, et a tuer un processus en laissant une transaction ouverte. Faire
     * cela sur un topic metier y laisserait des records abandonnes et une transaction pendante, donc
     * un dernier offset stable (LSO) fige : tout consumer {@code read_committed} de ce topic
     * resterait bloque jusqu'a l'expiration de la transaction. L'experience doit pouvoir casser les
     * choses sans casser la saga.
     */
    /**
     * Les suspicions de fraude, produites par {@code analytics-service} (P9-T5).
     *
     * <p>Cle : le {@code customerId}, le fait appartenant au client. Premier topic du depot
     * alimente par une topologie Kafka Streams plutot que par l'outbox d'un service : il n'y a
     * ici aucun changement d'etat en base a publier de facon transactionnelle, seulement une
     * derivation du flux. L'outbox n'aurait rien a garantir.
     */
    public static final String FRAUD_EVENTS = "shop.fraud.events.v1";

    /** Voir le javadoc ci-dessus : topic du laboratoire des transactions (phase 7). */
    public static final String LAB_TRANSACTIONS = "shop.lab.transactions.v1";

    /**
     * Topic du banc de mesure du cout de l'exactly-once (phase 7, P7-T5).
     * <b>Aucun evenement metier ne passe par la.</b>
     *
     * <p>WHY un topic distinct de {@link #LAB_TRANSACTIONS} : le banc y ecrit des centaines de
     * milliers de records, et {@code LAB_TRANSACTIONS} est le topic ou l'on compte des offsets a la
     * main pour observer un LSO fige. Les melanger rendrait P7-T4 inrejouable.
     *
     * <p>WHY 3 partitions et non 1 : le commit d'une transaction ecrit un marqueur de controle
     * <b>par partition touchee</b>, et c'est une part du cout que P7-T5 doit chiffrer. Mesurer sur
     * une seule partition rendrait un cout artificiellement bas — et comme les topics metier en ont
     * 3, ce serait un chiffre sans rapport avec celui qu'on paie en production.
     */
    public static final String LAB_THROUGHPUT = "shop.lab.throughput.v1";

    /** Topic de rejeu etage (phase 4). {@code n} commence a 1. */
    public static String retry(String topic, int n) {
        return topic + ".retry-" + n;
    }

    /** Dead letter topic (phase 4). */
    public static String deadLetter(String topic) {
        return topic + ".dlt";
    }

    private Topics() {
    }
}
