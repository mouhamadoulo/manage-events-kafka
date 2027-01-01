package com.formation.eda.payment;

import com.formation.eda.kafka.security.ApiSecurityConfiguration;
import com.formation.eda.kafka.health.KafkaHealthConfiguration;
import com.formation.eda.kafka.outbox.OutboxConfiguration;
import com.formation.eda.kafka.reliability.ConsumerReliabilityConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Autorise ou refuse le paiement. Participant de la saga.
 *
 * <p>WHY les deux configurations sont importees explicitement : {@code common-kafka} ne declare
 * aucune auto-configuration, volontairement (cf. {@link ConsumerReliabilityConfiguration}). Un
 * service prend ce dont il a besoin, et cela se lit ici.
 *
 * <p><b>WHY {@code @EnableScheduling}</b> : sans lui, le polling de l'outbox serait <b>inerte et
 * muet</b>. Aucun avertissement au demarrage, la ligne d'outbox serait ecrite, {@code attempts}
 * resterait a 0, et le topic resterait vide — exactement la panne qui a coute quatre taches a
 * order-service (CLAUDE.md §5). L'annotation vit ici et non dans {@code OutboxConfiguration}
 * parce qu'activer l'ordonnancement engage tout le contexte du service, pas la bibliotheque :
 * l'y mettre forcerait l'ordonnancement sur tout service qui importe l'outbox, y compris un
 * futur service qui n'ecrirait l'outbox que dans ses tests. En contrepartie, l'oubli est
 * silencieux — d'ou le test de cablage de {@code PaymentServiceApplicationTest}.
 */
@SpringBootApplication
@EnableScheduling
@Import({ConsumerReliabilityConfiguration.class, OutboxConfiguration.class,
        KafkaHealthConfiguration.class, ApiSecurityConfiguration.class})
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
