package com.formation.eda.kafka.outbox;

/**
 * Publie <b>une</b> ligne d'outbox, dans sa propre transaction.
 *
 * <p>Une interface, pour que {@link OutboxPublisher} — qui porte la logique d'ordre — se teste
 * sans base ni broker. L'implémentation transactionnelle est
 * {@link TransactionalOutboxRowPublisher}.
 */
public interface OutboxRowPublisher {

    /**
     * @throws RuntimeException si la publication échoue. L'appelant arrête alors l'agrégat ;
     *         l'enregistrement de l'échec est la responsabilité de l'implémentation, qui doit
     *         le faire dans une transaction <b>distincte</b> — sinon la trace serait annulée
     *         avec la publication qui a échoué.
     */
    void publishOne(OutboxRecord record);
}
