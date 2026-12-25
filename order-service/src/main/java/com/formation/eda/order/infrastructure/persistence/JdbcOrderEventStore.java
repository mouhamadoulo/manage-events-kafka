package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.util.List;

/**
 * L'event store sur Postgres.
 *
 * <p><b>WHY du JDBC et non JPA.</b> Les deux instructions de ce fichier font chacune une chose que
 * l'entite ne donne pas : un {@code on conflict ... do nothing} dont le <b>nombre de lignes est la
 * reponse</b>, et un {@code ?::jsonb} que le mapping ne sait pas exprimer sans type personnalise.
 * Les cacher derriere un repository ajouterait deux indirections pour masquer deux instructions
 * SQL qui disent exactement ce qu'elles font.
 */
public class JdbcOrderEventStore implements OrderEventStore {

    /**
     * WHY {@code on conflict (aggregate_id, sequence) do nothing} et non un {@code insert} nu : au
     * rejeu, reecrire un evenement deja stocke est le cas <b>normal</b>, et une exception ferait
     * annuler la transaction de l'appelant pour une situation ordinaire.
     *
     * <p>L'arbitre nomme ici est la cle primaire, et c'est le <b>seul</b> index unique de la table.
     * Une seconde contrainte unique — par exemple sur {@code event_id} — ferait lever cette
     * instruction sous concurrence au lieu de ne rien faire, et le defaut serait invisible en
     * sequentiel (CLAUDE.md §5, paye sur {@code shipment}). {@code OrderEventStoreIT} tient cet
     * invariant, en comptant les index UNIQUE de la table et en ecrivant a 8 threads.
     *
     * <p>PIEGE jsonb : sans le {@code ?::jsonb}, l'insert echoue sur « column is of type jsonb but
     * expression is of type character varying ».
     */
    private static final String APPEND = """
            insert into order_events
                   (aggregate_id, sequence, event_type, event_id, occurred_at, payload)
            values (?, ?, ?, ?, ?, ?::jsonb)
            on conflict (aggregate_id, sequence) do nothing
            """;

    /**
     * L'{@code order by sequence} n'est pas decoratif : l'histoire d'un agregat n'a de sens que
     * dans l'ordre, et Postgres ne promet aucun ordre sans lui — pas meme celui de la cle primaire,
     * quoi qu'en laisse croire le plan d'execution du moment.
     */
    private static final String LOAD = """
            select aggregate_id, sequence, event_type, event_id, occurred_at, payload
              from order_events
             where aggregate_id = ?
             order by sequence
            """;

    /**
     * {@code coalesce(max(...), 0)} plutot qu'un {@code Optional} cote Java : un agregat neuf rend
     * alors 0, et « la prochaine sequence est {@code lastSequence + 1} » reste vrai sans cas
     * particulier. Un {@code max()} sur un ensemble vide rend {@code null}, pas 0 — c'est le
     * {@code coalesce} qui fait le travail, et l'oublier donnerait un {@code NullPointerException}
     * au premier evenement d'une commande, donc sur le chemin le plus frequent.
     */
    private static final String LAST_SEQUENCE = """
            select coalesce(max(sequence), 0)
              from order_events
             where aggregate_id = ?
            """;

    private final JdbcClient jdbc;

    public JdbcOrderEventStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean append(OrderEventRecord event) {
        return jdbc.sql(APPEND)
                .param(event.aggregateId())
                .param(event.sequence())
                .param(event.eventType())
                .param(event.eventId())
                .param(Timestamp.from(event.occurredAt()))
                .param(event.payload())
                .update() == 1;
    }

    @Override
    public List<OrderEventRecord> load(String aggregateId) {
        return jdbc.sql(LOAD)
                .param(aggregateId)
                .query(JdbcOrderEventStore::toRecord)
                .list();
    }

    @Override
    public long lastSequence(String aggregateId) {
        return jdbc.sql(LAST_SEQUENCE)
                .param(aggregateId)
                .query(Long.class)
                .single();
    }

    private static OrderEventRecord toRecord(ResultSet rs, int rowNum) throws java.sql.SQLException {
        return new OrderEventRecord(
                rs.getString("aggregate_id"),
                rs.getLong("sequence"),
                rs.getString("event_type"),
                rs.getObject("event_id", java.util.UUID.class),
                rs.getTimestamp("occurred_at").toInstant(),
                rs.getString("payload"));
    }
}
