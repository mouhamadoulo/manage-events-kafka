package com.formation.eda.order.infrastructure.persistence;

import org.springframework.data.repository.CrudRepository;

/**
 * Acces a l'etat des commandes.
 *
 * <p>{@code CrudRepository} et non {@code JpaRepository} : on n'a besoin ni de pagination ni de
 * {@code flush()} public ici. Jetable avec l'entite en phase 8.
 */
public interface OrderRepository extends CrudRepository<OrderEntity, String> {
}
