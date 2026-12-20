package com.formation.eda.order.infrastructure.persistence;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OrderColumn;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Etat d'une commande, en base.
 *
 * <p><b>Volontairement maigre, et jetable.</b> La phase 8 remplace cet etat par l'histoire de
 * l'agregat (P8-T1 : table {@code order_events}, P8-T2 : agregat reconstruit par
 * {@code apply()}). Modeliser ici une commande complete serait du travail a jeter.
 *
 * <p>WHY elle existe quand meme : sans etat en base, il n'y a pas de dual-write. C'est cet
 * {@code INSERT} et celui de l'outbox qui doivent tenir dans une seule transaction, et c'est
 * tout l'objet de la phase 5.
 *
 * <p>WHY pas de Lombok ici alors que CLAUDE.md §4 le tolere sur les entites : six champs et un
 * constructeur, l'annotation couterait plus a lire qu'elle n'economise. Les records
 * d'evenements, eux, ne peuvent de toute facon pas en avoir.
 *
 * <p>WHY {@code orderId} en cle primaire {@code text} et non un identifiant genere par la
 * base : l'identite est decidee AVANT l'ecriture, parce qu'elle est aussi la cle de partition
 * Kafka. Un identifiant attribue par la base obligerait a publier sans cle — donc a perdre
 * l'ordre — ou a attendre l'insert.
 */
@Entity
@Table(name = "orders")
public class OrderEntity {

    @Id
    @Column(name = "order_id")
    private String orderId;

    @Column(name = "customer_id", nullable = false)
    private String customerId;

    @Column(nullable = false)
    private String status;

    @Column(name = "total_amount", nullable = false)
    private BigDecimal totalAmount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * La correlation de l'affaire, depuis son premier evenement.
     *
     * <p>WHY la garder sur l'agregat : une commande qui <b>expire</b> doit publier un
     * {@code OrderCancelled}, et une expiration n'a aucune enveloppe d'ou partir. Sans cette
     * colonne, l'annulation naitrait avec une correlation neuve et la trace serait coupee
     * exactement la ou elle sert le plus : sur la saga qui est morte (P6-T7).
     */
    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    /**
     * Les lignes de la commande (P6-T5).
     *
     * <p>Elles existent pour UNE raison : savoir combien de reponses de stock la commande attend.
     * Voir {@link OrderLineEmbeddable} pour le detail, et pourquoi elles passent par Hibernate et
     * non par un insert JDBC.
     *
     * <p>{@code @OrderColumn} nourrit {@code line_no} : la cle primaire est
     * {@code (order_id, line_no)} et non {@code (order_id, sku)}, parce que rien n'interdit a une
     * commande de porter deux lignes sur le meme article. Le comptage, lui, se fait sur les
     * {@code sku} <b>distincts</b> — une question posee a ces lignes, pas leur forme de stockage.
     */
    @ElementCollection
    @CollectionTable(name = "order_line", joinColumns = @JoinColumn(name = "order_id"))
    @OrderColumn(name = "line_no")
    private List<OrderLineEmbeddable> lines = new ArrayList<>();

    /** Requis par JPA. */
    protected OrderEntity() {
    }

    public OrderEntity(String orderId, String customerId, String status,
                       BigDecimal totalAmount, String currency, Instant createdAt,
                       String correlationId, List<OrderLineEmbeddable> lines) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.status = status;
        this.totalAmount = totalAmount;
        this.currency = currency;
        this.createdAt = createdAt;
        this.correlationId = correlationId;
        this.lines = new ArrayList<>(lines);
    }

    public String getOrderId() {
        return orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public String getStatus() {
        return status;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public String getCurrency() {
        return currency;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public List<OrderLineEmbeddable> getLines() {
        return List.copyOf(lines);
    }
}
