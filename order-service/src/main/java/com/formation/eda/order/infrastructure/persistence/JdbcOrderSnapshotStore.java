package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderSnapshot;
import com.formation.eda.order.domain.OrderSnapshotStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

import java.sql.ResultSet;
import java.util.List;
import java.util.Optional;

/**
 * Le cache de photographies sur Postgres (P8-T7).
 *
 * <p><b>Toute lecture degradee rend {@link Optional#empty()}</b>, jamais une exception : un payload
 * illisible, un etat qui ne se deserialise plus, une colonne devenue incoherente. Le repli integral
 * reste capable de servir la demande, donc un cache n'a pas le droit de faire echouer une lecture.
 * C'est la difference de nature avec {@code JacksonOrderEventDecoder}, qui <b>leve</b> sur un
 * payload illisible : la, le payload est la verite, et ne pas pouvoir le lire est une panne.
 */
public class JdbcOrderSnapshotStore implements OrderSnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(JdbcOrderSnapshotStore.class);

    /**
     * {@code do update} sans condition, contrairement a {@code order_summary} : il n'y a pas de
     * lecteur a proteger d'un retour en arriere, seulement une photo a remplacer.
     */
    private static final String SAVE = """
            insert into order_snapshot (aggregate_id, version, format, state, created_at)
            values (?, ?, ?, ?::jsonb, now())
            on conflict (aggregate_id) do update
               set version    = excluded.version,
                   format     = excluded.format,
                   state      = excluded.state,
                   created_at = excluded.created_at
            """;

    private static final String FIND = """
            select version, format, state
              from order_snapshot
             where aggregate_id = ?
            """;

    private static final String CLEAR = "delete from order_snapshot";

    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    public JdbcOrderSnapshotStore(JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    @Override
    public void save(String aggregateId, OrderSnapshot snapshot) {
        jdbc.sql(SAVE)
                .param(aggregateId)
                .param(snapshot.state().version())
                .param(snapshot.format())
                .param(mapper.writeValueAsString(snapshot.state()))
                .update();
    }

    @Override
    public Optional<OrderSnapshot> find(String aggregateId) {
        List<OrderSnapshot> found = jdbc.sql(FIND)
                .param(aggregateId)
                .query((ResultSet rs, int rowNum) -> toSnapshot(aggregateId, rs))
                .list();
        return found.isEmpty() ? Optional.empty() : Optional.ofNullable(found.getFirst());
    }

    private OrderSnapshot toSnapshot(String aggregateId, ResultSet rs) throws java.sql.SQLException {
        String format = rs.getString("format");
        String state = rs.getString("state");
        long version = rs.getLong("version");
        try {
            Order order = mapper.readValue(state, Order.class);
            if (order.version() != version) {
                // La colonne version et l'etat serialise disent deux choses differentes. L'un des
                // deux a ete ecrit a la main, ou la forme a change sans que l'empreinte ne bouge.
                // Reprendre le repli sur une base dont on ne sait pas ou elle s'arrete produirait
                // un etat coherent et faux : on jette.
                log.warn("photo de {} incoherente : colonne version {} contre etat version {} — "
                        + "photo ignoree, repli integral", aggregateId, version, order.version());
                return null;
            }
            return new OrderSnapshot(order, format);
        } catch (RuntimeException e) {
            // Volontairement large : TOUTE lecture ratee d'un cache doit se solder par « pas de
            // cache », jamais par une lecture en echec.
            log.warn("photo de {} illisible — photo ignoree, repli integral", aggregateId, e);
            return null;
        }
    }

    @Override
    public int clear() {
        return jdbc.sql(CLEAR).update();
    }
}
