package com.formation.eda.order.application;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Simule la transaction qu'un gestionnaire poserait, le temps d'un test.
 *
 * <p>WHY cette extension existe : {@link OrderEventAppender} refuse d'ecrire hors transaction, et
 * les tests unitaires de ce depot construisent les services au {@code new}, donc <b>sans proxy
 * Spring, donc sans transaction</b>. Sans ce drapeau, tout test unitaire d'un service qui ecrit
 * l'histoire echouerait sur le garde-fou — ce qui est exactement ce que le garde-fou doit faire,
 * et pourquoi il ne pouvait pas etre un {@code @Transactional(propagation = MANDATORY)} : cette
 * annotation-la ne serait jamais evaluee ici, et se presenterait comme verifiee sans l'etre.
 *
 * <p>Ce qu'elle ne simule PAS, et qu'aucun test unitaire ne peut simuler : l'atomicite. Le drapeau
 * dit « une transaction est active », il n'en ouvre aucune. Les doublures en memoire ne savent pas
 * revenir en arriere. La propriete « l'histoire, l'etat et l'outbox sont commites ensemble » se
 * prouve sur une vraie base, dans {@code SingleTransactionIT}.
 */
public final class InTransaction implements BeforeEachCallback, AfterEachCallback {

    @Override
    public void beforeEach(ExtensionContext context) {
        TransactionSynchronizationManager.setActualTransactionActive(true);
    }

    @Override
    public void afterEach(ExtensionContext context) {
        // clear() et non setActualTransactionActive(false) : le gestionnaire porte un etat par
        // thread, et les threads sont reutilises d'un test a l'autre.
        TransactionSynchronizationManager.clear();
    }
}
