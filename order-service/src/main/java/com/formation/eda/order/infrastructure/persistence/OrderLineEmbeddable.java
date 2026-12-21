package com.formation.eda.order.infrastructure.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.math.BigDecimal;

/**
 * Une ligne de commande, en base.
 *
 * <p><b>WHY elle arrive en P6-T5 alors que l'entite etait volontairement maigre.</b> Pour savoir
 * qu'une commande est entierement servie, {@code order-service} doit savoir combien d'articles elle
 * attend ({@code docs/saga-commande.md} §6.2). L'information est dans {@code OrderPlaced}, mais ce
 * service ne relit pas ses propres evenements avant la phase 8 : il l'ecrit donc en base, dans la
 * meme transaction que la commande et sa ligne d'outbox.
 *
 * <p><b>WHY une {@code @ElementCollection} et non un insert JDBC a cote.</b> {@code order_line} a
 * une cle etrangere vers {@code orders}, et {@code CrudRepository.save} sur une entite a identifiant
 * <b>assigne</b> ne fait qu'un {@code persist} : l'{@code INSERT} du parent n'a pas encore atteint
 * la base. Un insert JDBC dans la foulee violerait donc la cle etrangere, de facon intermittente et
 * incomprehensible. En confiant les deux a Hibernate, c'est lui qui ordonne les instructions.
 */
@Embeddable
public class OrderLineEmbeddable {

    @Column(nullable = false)
    private String sku;

    @Column(nullable = false)
    private int quantity;

    @Column(name = "unit_price", nullable = false)
    private BigDecimal unitPrice;

    /** Requis par JPA. */
    protected OrderLineEmbeddable() {
    }

    public OrderLineEmbeddable(String sku, int quantity, BigDecimal unitPrice) {
        this.sku = sku;
        this.quantity = quantity;
        this.unitPrice = unitPrice;
    }

    public String getSku() {
        return sku;
    }

    public int getQuantity() {
        return quantity;
    }

    public BigDecimal getUnitPrice() {
        return unitPrice;
    }
}
