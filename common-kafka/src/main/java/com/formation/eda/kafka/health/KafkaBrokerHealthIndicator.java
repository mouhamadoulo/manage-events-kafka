package com.formation.eda.kafka.health;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * Le broker repond-il (P11-T6).
 *
 * <h2>Pourquoi ce fichier existe</h2>
 *
 * <p>Spring Boot 4.2.0 ne livre <b>aucun</b> indicateur de sante pour Kafka : le module
 * {@code spring-boot-kafka} n'en contient pas une classe (verifie par {@code jar tf}), la ou
 * {@code spring-boot-jdbc} apporte celui de la {@code DataSource}. Un service de ce depot peut
 * donc repondre {@code UP} sur {@code /actuator/health} alors qu'il ne peut ni lire ni ecrire
 * un seul evenement — c'est exactement ce que faisaient les six avant cette tache.
 *
 * <h2>Pourquoi DOWN ici, et pourquoi seulement dans la sonde de disponibilite</h2>
 *
 * <p>{@code DOWN} est juste : sans broker, le service ne peut rien servir. Mais il ne doit pas
 * entrer dans la sonde de <i>vivacite</i> (liveness), qui, elle, fait redemarrer le conteneur.
 * Redemarrer n'approche pas un broker mort, et les N instances redemarreraient toutes en meme
 * temps — puis se jetteraient ensemble sur le broker a son retour. La configuration de chaque
 * service met donc cet indicateur dans le groupe {@code readiness} et <b>jamais</b> dans
 * {@code liveness} ; un test le verifie, cette distinction etant invisible a la compilation.
 */
public class KafkaBrokerHealthIndicator implements HealthIndicator {

    private final Admin admin;
    private final Duration timeout;

    public KafkaBrokerHealthIndicator(Admin admin, Duration timeout) {
        this.admin = admin;
        this.timeout = timeout;
    }

    @Override
    public Health health() {
        long debut = System.nanoTime();
        try {
            DescribeClusterResult cluster = admin.describeCluster();
            // WHY `get(timeout)` et non `get()` : les options d'AdminClient portent deja un
            // `default.api.timeout.ms`, mais il vaut 60 s par defaut. Une sonde qui met une
            // minute a repondre est indiscernable d'un service bloque — et l'orchestrateur a
            // tranche bien avant.
            String clusterId = cluster.clusterId().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            int noeuds = cluster.nodes().get(timeout.toMillis(), TimeUnit.MILLISECONDS).size();
            return Health.up()
                    .withDetail("clusterId", clusterId)
                    .withDetail("nodes", noeuds)
                    .withDetail("responseMillis", millisDepuis(debut))
                    .build();
        } catch (InterruptedException interruption) {
            Thread.currentThread().interrupt();
            return Health.down(interruption).withDetail("responseMillis", millisDepuis(debut)).build();
        } catch (Exception echec) {
            // WHY la cause RACINE : l'echec arrive enveloppe dans une ExecutionException, dont le
            // message est le meme pour toutes les pannes du monde. Meme raisonnement que pour la
            // journalisation des abandons en DLT (P6-T3).
            Throwable racine = echec.getCause() != null ? echec.getCause() : echec;
            return Health.down()
                    .withDetail("error", decrire(racine))
                    .withDetail("timeoutMillis", timeout.toMillis())
                    .withDetail("responseMillis", millisDepuis(debut))
                    .build();
        }
    }

    /**
     * WHY ne pas se contenter de {@code getMessage()} : la panne la plus frequente de cette
     * sonde est un {@code java.util.concurrent.TimeoutException}, dont le message est
     * <b>null</b>. Le detail affiche valait donc litteralement {@code "TimeoutException: null"},
     * mesure a l'appui — un operateur y lit un defaut de l'outil plutot que la reponse a sa
     * question. Dans un depot ou une ligne de journal sert de preuve, une preuve illisible ne
     * vaut pas mieux qu'une absence de preuve.
     */
    private static String decrire(Throwable racine) {
        if (racine instanceof TimeoutException) {
            return "le broker n'a pas repondu dans le delai imparti";
        }
        String message = racine.getMessage();
        return racine.getClass().getSimpleName() + (message == null ? "" : " : " + message);
    }

    private static long millisDepuis(long debutNanos) {
        return (System.nanoTime() - debutNanos) / 1_000_000;
    }
}
