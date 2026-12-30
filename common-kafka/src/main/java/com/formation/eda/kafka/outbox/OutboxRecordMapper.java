package com.formation.eda.kafka.outbox;

import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Colonnes vers {@link OutboxRecord}, en un seul endroit.
 *
 * <p>Deux requetes lisent ces memes colonnes — la liste des candidats et le verrouillage d'une
 * ligne. Un mapping recopie divergerait silencieusement le jour ou une colonne s'ajoute.
 *
 * <p>Le payload est lu via {@code payload::text} cote SQL : sans la conversion, le pilote rend
 * un {@code PGobject} et non une {@code String}.
 */
enum OutboxRecordMapper implements RowMapper<OutboxRecord> {

    INSTANCE;

    @Override
    public OutboxRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new OutboxRecord(
                rs.getLong("id"),
                rs.getString("aggregate_id"),
                rs.getLong("aggregate_sequence"),
                rs.getString("event_type"),
                UUID.fromString(rs.getString("event_id")),
                rs.getString("correlation_id"),
                rs.getString("partition_key"),
                rs.getString("topic"),
                rs.getString("payload"),
                rs.getInt("attempts"),
                rs.getString("traceparent"));
    }
}
