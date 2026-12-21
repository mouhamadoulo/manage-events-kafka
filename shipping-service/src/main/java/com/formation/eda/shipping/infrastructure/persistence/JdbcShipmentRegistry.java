package com.formation.eda.shipping.infrastructure.persistence;

import com.formation.eda.shipping.domain.Shipment;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.util.Optional;

/** Le registre des expeditions, sur Postgres. */
public class JdbcShipmentRegistry implements ShipmentRegistry {

    /**
     * WHY {@code on conflict (order_id) do nothing} et non un {@code select} puis un
     * {@code insert} : entre les deux, une autre transaction peut poser l'expedition. Ici c'est la
     * cle primaire qui tranche, en une instruction, sans verrou applicatif — et le nombre de lignes
     * ecrites <b>est</b> la reponse.
     *
     * <p><b>Un seul arbitre.</b> {@code on conflict (order_id)} ne couvre que cette contrainte :
     * toute autre contrainte unique sur {@code shipment} ferait <b>lever</b> cette instruction au
     * lieu de lui faire ne rien faire, et seulement sous concurrence (cf. le commentaire de
     * {@code V100__shipping.sql}). La table n'a donc qu'un seul index unique, et un test le
     * verifie.
     */
    private static final String CLAIM = """
            insert into shipment (order_id, shipment_id, carrier, tracking_number, created_at)
            values (?, ?, ?, ?, ?)
            on conflict (order_id) do nothing
            """;

    private static final String FIND = """
            select order_id, shipment_id, carrier, tracking_number, created_at
              from shipment
             where order_id = ?
            """;

    private final JdbcClient jdbcClient;

    public JdbcShipmentRegistry(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean claim(Shipment shipment) {
        return jdbcClient.sql(CLAIM)
                .param(1, shipment.orderId())
                .param(2, shipment.shipmentId())
                .param(3, shipment.carrier())
                .param(4, shipment.trackingNumber())
                .param(5, java.sql.Timestamp.from(shipment.createdAt()))
                .update() == 1;
    }

    @Override
    public Optional<Shipment> find(String orderId) {
        return jdbcClient.sql(FIND)
                .param(1, orderId)
                .query((ResultSet rs, int rowNum) -> new Shipment(
                        rs.getString("order_id"),
                        rs.getString("shipment_id"),
                        rs.getString("carrier"),
                        rs.getString("tracking_number"),
                        rs.getTimestamp("created_at").toInstant()))
                .optional();
    }
}
