package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.ExpiredSaga;
import com.formation.eda.order.domain.OrderSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.util.LinkedHashSet;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * L'etat de la saga, sur Postgres.
 *
 * <p><b>WHY du JDBC alors que {@code PlaceOrderService} passe par JPA.</b> Ce qui est ecrit ici
 * demande deux choses que l'entite ne donne pas : un {@code select ... for update} explicite, et un
 * {@code update} <b>conditionne a l'etat attendu</b> dont le nombre de lignes <b>est</b> la reponse.
 * Avec JPA, le verrou passerait par un {@code LockModeType} sur un repository, et la condition par
 * une relecture — deux indirections pour cacher deux instructions SQL qui disent exactement ce
 * qu'elles font. L'entite {@code OrderEntity} est de toute facon jetable en phase 8, qui remplace
 * cet etat par l'histoire de l'agregat.
 */
public class JdbcOrderSagaStore implements OrderSagaStore {

    /**
     * WHY {@code for update} <b>sans</b> {@code skip locked}, contrairement a l'outbox : la commande
     * est <b>nommee</b>. L'outbox prend n'importe quelle ligne en attente, donc sauter une ligne
     * verrouillee ne coute rien ; ici, sauter reviendrait a conclure que la commande n'existe pas
     * alors qu'elle est seulement occupee par un autre thread du conteneur.
     */
    private static final String LOCK = """
            select order_id, customer_id, status
              from orders
             where order_id = ?
               for update
            """;

    /**
     * WHY la condition {@code and status = ?} alors que l'appelant tient deja le verrou : c'est une
     * ceinture. Elle ne doit jamais echouer ; si elle echoue, c'est qu'un chemin de code a perdu le
     * verrou, et il vaut mieux l'apprendre par une transition refusee que par un etat terminal
     * ecrase en silence.
     */
    private static final String ADVANCE = """
            update orders
               set status = ?,
                   status_changed_at = clock_timestamp()
             where order_id = ?
               and status = ?
            """;

    /**
     * Tout le comptage idempotent tient dans la cle primaire {@code (order_id, sku)} et dans ce
     * {@code do nothing} : reinserer le meme article ne change rien, et « combien » se lit en
     * comptant des lignes distinctes. Aucun compteur n'est jamais incremente (§6.2).
     */
    private static final String RECORD_RESERVATION = """
            insert into order_reservation (order_id, sku, quantity)
            values (?, ?, ?)
            on conflict (order_id, sku) do nothing
            """;

    /** {@code distinct} : deux lignes de commande peuvent porter le meme article. */
    private static final String EXPECTED_SKUS = """
            select distinct sku
              from order_line
             where order_id = ?
             order by sku
            """;

    /**
     * Les commandes que le temps a abandonnees.
     *
     * <p>Le predicat est <b>exactement</b> celui de l'index partiel {@code orders_unfinished_idx}
     * cree en P6-T5 : sans cette coincidence, Postgres ne pourrait pas s'en servir et le balayage
     * lirait toute la table a chaque tour. La table des commandes est la seule de ce service qui
     * grossisse sans fin.
     *
     * <p>{@code for update skip locked} : n'importe quelle commande expiree fait l'affaire, et
     * celle qu'une autre instance tient deja sera annulee par elle. C'est l'inverse exact du
     * verrou de {@link #LOCK}, qui vise une commande nommee.
     */
    private static final String LOCK_EXPIRED = """
            select order_id, customer_id, status, correlation_id,
                   extract(epoch from clock_timestamp() - status_changed_at) as stuck_seconds
              from orders
             where status not in ('COMPLETED', 'CANCELLED')
               and status_changed_at < clock_timestamp() - ?::interval
             order by status_changed_at
             limit ?
               for update skip locked
            """;

    private static final String RESERVED_SKUS = """
            select sku
              from order_reservation
             where order_id = ?
             order by sku
            """;

    private final JdbcClient jdbcClient;

    public JdbcOrderSagaStore(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Optional<OrderSaga> lock(String orderId) {
        return jdbcClient.sql(LOCK)
                .param(1, orderId)
                .query((ResultSet rs, int rowNum) -> new OrderSaga(
                        rs.getString("order_id"),
                        rs.getString("customer_id"),
                        OrderStatus.valueOf(rs.getString("status"))))
                .optional();
    }

    @Override
    public boolean advance(String orderId, OrderStatus expected, OrderStatus next) {
        return jdbcClient.sql(ADVANCE)
                .param(1, next.name())
                .param(2, orderId)
                .param(3, expected.name())
                .update() == 1;
    }

    @Override
    public boolean recordReservation(String orderId, String sku, int quantity) {
        return jdbcClient.sql(RECORD_RESERVATION)
                .param(1, orderId)
                .param(2, sku)
                .param(3, quantity)
                .update() == 1;
    }

    @Override
    public List<ExpiredSaga> lockExpired(Duration timeout, int limit) {
        // WHY l'intervalle en TEXTE caste par Postgres, et non un Instant calcule en Java : la
        // borne doit etre lue avec l'horloge de la BASE. Deux instances dont les horloges
        // derivent de quelques secondes annuleraient sinon des commandes a des ages differents,
        // et le test « expire apres 15 min » deviendrait « expire apres 15 min, a la derive
        // pres » — exactement le genre d'ecart qu'on ne voit qu'en production.
        return jdbcClient.sql(LOCK_EXPIRED)
                .param(1, timeout.toSeconds() + " seconds")
                .param(2, limit)
                .query((rs, rowNum) -> new ExpiredSaga(
                        rs.getString("order_id"),
                        rs.getString("customer_id"),
                        OrderStatus.valueOf(rs.getString("status")),
                        rs.getString("correlation_id"),
                        // extract(epoch ...) rend des SECONDES, pas un interval : un
                        // interval Postgres n'a pas de conversion JDBC vers un nombre, et le
                        // lire en double leverait a l'execution — jamais a la compilation.
                        Duration.ofMillis(Math.round(
                                rs.getDouble("stuck_seconds") * 1000))))
                .list();
    }

    @Override
    public Set<String> expectedSkus(String orderId) {
        return new LinkedHashSet<>(
                jdbcClient.sql(EXPECTED_SKUS).param(1, orderId).query(String.class).list());
    }

    @Override
    public Set<String> reservedSkus(String orderId) {
        return new LinkedHashSet<>(
                jdbcClient.sql(RESERVED_SKUS).param(1, orderId).query(String.class).list());
    }
}
