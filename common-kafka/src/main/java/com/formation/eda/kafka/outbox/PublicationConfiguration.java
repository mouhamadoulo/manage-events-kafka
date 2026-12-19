package com.formation.eda.kafka.outbox;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Le port de sortie « publier un evenement », pour les services qui en ont besoin.
 *
 * <p>WHY une configuration importee et non un {@code @Component} : {@link KafkaEventPublisher}
 * vit dans {@code common-kafka}, donc hors du scan de composants des services
 * ({@code com.formation.eda.order}, {@code ...notification}). Un {@code @Component} y est
 * invisible, et le contexte echoue au demarrage sur une dependance manquante — constate en
 * deplacant cette classe. C'est la meme decision que pour la mecanique de fiabilite de la
 * phase 4 : ce qui vient de {@code common-kafka} s'active par un {@code @Import} qu'on peut
 * lire, jamais par un scan.
 */
@Configuration(proxyBeanMethods = false)
public class PublicationConfiguration {

    /**
     * WHY le template est qualifie et non resolu par type : payment-service est le premier
     * service a importer A LA FOIS l'outbox et la mecanique de fiabilite de la phase 4, et les
     * deux declarent un {@code KafkaTemplate<String, Object>} —
     * {@code outboxKafkaTemplate} (horloges courtes, parce que la transaction de publication
     * reste ouverte pendant l'envoi) et {@code eventDltTemplate} (republication vers un etage de
     * retry ou la DLT). Sans qualificatif, le contexte refuse de demarrer :
     * {@code expected single matching bean but found 2: eventDltTemplate, outboxKafkaTemplate}.
     *
     * <p>L'erreur est franche, mais le choix ne l'etait pas : un {@code @Primary} pose quelque
     * part aurait fait publier l'outbox avec les horloges longues de la DLT, et une ligne en
     * echec aurait alors tenu une connexion Hikari et un verrou de ligne pendant deux minutes,
     * toutes les 500 ms. Nommer le template ici est ce qui rend ce couplage visible.
     */
    @Bean
    KafkaEventPublisher kafkaEventPublisher(
            @Qualifier("outboxKafkaTemplate") KafkaTemplate<String, Object> outboxKafkaTemplate) {
        return new KafkaEventPublisher(outboxKafkaTemplate);
    }
}
