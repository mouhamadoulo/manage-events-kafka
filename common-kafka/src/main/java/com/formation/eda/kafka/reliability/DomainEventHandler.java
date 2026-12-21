package com.formation.eda.kafka.reliability;

import com.formation.eda.events.DomainEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Point d'entree unique d'un participant de la saga.
 *
 * <p>Les cinq services de la phase 6 ont ecrit, chacun de son cote, la <b>meme</b> signature :
 * {@code void handle(ConsumerRecord<String, DomainEvent>)}. Ce n'est pas une coincidence — c'est
 * la forme que la choregraphie impose. Un participant n'expose pas un service appelable, il
 * expose une reaction : un evenement arrive, il en tire les consequences, et personne n'attend
 * de reponse. La seule chose qu'un listener peut faire d'un record est donc de le lui passer.
 *
 * <p>WHY une interface plutot que cinq classes qui se ressemblent : tant que la signature n'etait
 * qu'une convention, le corps des methodes de retry devait etre recopie dans chaque service pour
 * pouvoir appeler {@code handler.handle(...)}. Nomme, ce contrat permet a
 * {@link RetryStageSupport#processRetryRecord} d'exister une fois pour les cinq — et c'est la
 * <b>regle de l'etage de retry</b> (verifier l'echeance d'abord, et <b>lever</b> si elle n'est pas
 * atteinte) qui cesse ainsi d'etre redite cinq fois.
 *
 * <p>WHY le {@link ConsumerRecord} entier et non le seul evenement : le traitement a besoin des
 * en-tetes (l'{@code eventId} pour la deduplication, l'{@code x-origin-timestamp} pour l'echeance)
 * et du topic d'origine, qui dit de quel etage le record sort. Un handler qui ne recevrait que le
 * payload ne pourrait ni se deduplicquer ni savoir s'il est en retard.
 */
@FunctionalInterface
public interface DomainEventHandler {

    /**
     * @param record record a traiter. Sa valeur peut etre {@code null} : un echec de
     *               deserialisation arrive ici sous cette forme (cf.
     *               {@code ErrorHandlingDeserializer}), et c'est au handler de le classer.
     * @throws RuntimeException toute sortie en echec doit <b>lever</b>. La marque d'idempotence
     *         est posee <b>avant</b> le traitement : un chemin de sortie normal sans travail fait
     *         laisse la marque en place et le record sera saute au passage suivant
     *         (cf. {@code docs/patterns/04-retry-dlq-idempotence.md}).
     */
    void handle(ConsumerRecord<String, DomainEvent> record);
}
