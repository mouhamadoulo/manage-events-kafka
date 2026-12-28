package com.formation.eda.inventory.infrastructure.persistence;

import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.Reservation;
import com.formation.eda.inventory.domain.StockState;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Le stock et les reservations, sur Postgres.
 *
 * <p>Toute la difficulte de ce service tient dans {@link #lockAvailable(List)} : deux lignes de
 * SQL dont dependent l'exactitude du stock et l'absence d'interblocage.
 */
public class JdbcInventoryLedger implements InventoryLedger {

    /**
     * Lecture <b>verrouillante</b> du stock des articles demandes.
     *
     * <p>WHY {@code for update} : entre « il reste 1 » et « j'en prends 1 », une autre transaction
     * peut en prendre 1. Sans verrou, deux commandes concurrentes sur le dernier article passent
     * toutes les deux la verification applicative, et c'est la contrainte
     * {@code stock_available_positive} qui rattrape — en faisant echouer une commande pour une
     * raison illisible, apres avoir publie des evenements.
     *
     * <p>WHY <b>pas</b> {@code skip locked} ici, alors que l'outbox l'utilise : les deux resolvent
     * des problemes opposes. L'outbox veut que deux publishers se partagent des lignes
     * <b>interchangeables</b>, donc sauter une ligne prise ailleurs est exactement ce qu'il faut.
     * Ici, les lignes sont <b>nommees</b> : sauter l'article verrouille reviendrait a le croire
     * absent, et a annoncer une rupture de stock qui n'existe pas.
     *
     * <p>WHY {@code order by sku} <b>dans la requete</b> en plus du tri impose a l'appelant : c'est
     * l'ordre de verrouillage qui rend l'interblocage impossible, et il se joue ici. Deux commandes
     * qui partagent deux articles et les verrouillent en sens inverse se bloquent mutuellement ;
     * Postgres en tue une, et la commande part en retry pour une raison qui n'a rien a voir avec le
     * stock — de facon intermittente, donc difficile a reproduire.
     */
    private static final String LOCK_AVAILABLE = """
            select sku, available
              from stock
             where sku = any (?)
             order by sku
               for update
            """;

    /**
     * WHY {@code returning} : l'etat d'APRES part dans {@code StockStateChanged} (P9-T10), et
     * l'instruction qui modifie est la seule a le connaitre sans ambiguite. Le recalculer cote
     * application (« disponible moins la quantite ») ferait diverger le topic de la base des que
     * les deux compteraient differemment, et rien ne le signalerait ; le relire ensuite ajouterait
     * une requete pour une reponse que celle-ci rend deja.
     */
    private static final String RESERVE = """
            update stock
               set available = available - ?,
                   reserved = reserved + ?,
                   updated_at = clock_timestamp()
             where sku = ?
         returning sku, available, reserved
            """;

    /**
     * L'inverse exact de {@link #RESERVE}, dans UNE instruction : la somme
     * {@code available + reserved} est ce que la table garantit, et l'ecrire en deux temps
     * laisserait entre les deux un etat ou l'article existe en double ou pas du tout.
     */
    private static final String RELEASE = """
            update stock
               set available = available + ?,
                   reserved = reserved - ?,
                   updated_at = clock_timestamp()
             where sku = ?
         returning sku, available, reserved
            """;

    /**
     * Tout le stock, trie, pour l'amorcage du topic compacte.
     *
     * <p>Pas de {@code for update} : voir {@code InventoryLedger#allStock()}. Le tri n'est pas
     * decoratif — il rend la publication initiale reproductible, donc comparable d'un amorcage a
     * l'autre.
     */
    private static final String ALL_STOCK = """
            select sku, available, reserved
              from stock
             order by sku
            """;

    /**
     * La liberation, en une seule instruction conditionnee sur l'etat.
     *
     * <p>C'est elle qui decide s'il reste quelque chose a faire : une lecture suivie d'une
     * ecriture rendrait DEUX fois le stock d'un {@code OrderCancelled} relivre, et l'article
     * apparaitrait en double dans l'inventaire.
     */
    private static final String MARK_RELEASED = """
            update reservation
               set status = 'RELEASED'
             where order_id = ?
               and status = 'RESERVED'
            """;

    private static final String CLAIM = """
            insert into reservation (order_id, status, sku, decided_at)
            values (?, ?, ?, ?)
            on conflict (order_id) do nothing
            """;

    private static final String FIND = """
            select order_id, status, sku, decided_at
              from reservation
             where order_id = ?
            """;

    private final JdbcClient jdbcClient;

    public JdbcInventoryLedger(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Map<String, Integer> lockAvailable(List<String> skus) {
        Map<String, Integer> available = new LinkedHashMap<>();
        // Un article absent de la table ne rend pas de ligne : il reste donc hors de cette carte,
        // et l'appelant lit 0 par defaut. C'est le comportement voulu — un article inconnu est une
        // rupture, pas une panne.
        jdbcClient.sql(LOCK_AVAILABLE)
                .param(1, skus.toArray(String[]::new))
                .query((ResultSet rs, int rowNum) -> Map.entry(rs.getString("sku"), rs.getInt("available")))
                .list()
                .forEach(entry -> available.put(entry.getKey(), entry.getValue()));
        return available;
    }

    @Override
    public StockState reserve(String sku, int quantity) {
        // Ne peut rendre vide que si l'article a disparu entre le verrou et la mise a jour, donc
        // jamais — mais un stock qui se deduit de rien est exactement le genre de panne qu'on ne
        // veut pas decouvrir a l'inventaire.
        return move(RESERVE, sku, quantity, "reservation");
    }

    @Override
    public StockState release(String sku, int quantity) {
        // Meme garde que reserve() : un stock qui se cree a partir de rien est exactement le
        // genre de panne qu'on ne veut pas decouvrir a l'inventaire.
        return move(RELEASE, sku, quantity, "liberation");
    }

    @Override
    public List<StockState> allStock() {
        return jdbcClient.sql(ALL_STOCK).query(JdbcInventoryLedger::mapState).list();
    }

    /**
     * Le mouvement et la lecture de son resultat, en une instruction.
     *
     * <p>WHY {@code optional()} plutot que de compter les lignes modifiees : avec
     * {@code returning}, « aucune ligne rendue » et « aucune ligne modifiee » sont le meme fait.
     * Compter d'un cote et lire de l'autre ferait deux verifications pour une seule verite.
     */
    private StockState move(String sql, String sku, int quantity, String operation) {
        return jdbcClient.sql(sql)
                .param(1, quantity)
                .param(2, quantity)
                .param(3, sku)
                .query(JdbcInventoryLedger::mapState)
                .optional()
                .orElseThrow(() -> new IllegalStateException(
                        "article " + sku + " introuvable au moment de la " + operation));
    }

    @Override
    public boolean markReleased(String orderId) {
        return jdbcClient.sql(MARK_RELEASED).param(1, orderId).update() == 1;
    }

    @Override
    public boolean claim(Reservation reservation) {
        return jdbcClient.sql(CLAIM)
                .param(1, reservation.orderId())
                .param(2, reservation.status())
                .param(3, reservation.sku())
                .param(4, java.sql.Timestamp.from(reservation.decidedAt()))
                .update() == 1;
    }

    @Override
    public Optional<Reservation> find(String orderId) {
        return jdbcClient.sql(FIND)
                .param(1, orderId)
                .query(JdbcInventoryLedger::mapRow)
                .optional();
    }

    private static StockState mapState(ResultSet rs, int rowNum) throws SQLException {
        return new StockState(
                rs.getString("sku"),
                rs.getInt("available"),
                rs.getInt("reserved"));
    }

    private static Reservation mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new Reservation(
                rs.getString("order_id"),
                rs.getString("status"),
                rs.getString("sku"),
                rs.getTimestamp("decided_at").toInstant());
    }
}
