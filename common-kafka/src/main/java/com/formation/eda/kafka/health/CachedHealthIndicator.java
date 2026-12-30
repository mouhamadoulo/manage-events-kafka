package com.formation.eda.kafka.health;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * Reutilise le verdict d'un indicateur pendant une duree courte (P11-T6).
 *
 * <p>WHY : chaque verdict de {@link KafkaBrokerHealthIndicator} et de
 * {@link ConsumerLagHealthIndicator} coute des allers-retours au broker, et
 * {@code /actuator/health} est appele par l'orchestrateur, par la supervision et par des humains
 * a la fois. Sans cache, la sonde de sante devient elle-meme une charge — et sur un broker qui
 * fatigue, la supervision acheve ce qu'elle mesure.
 *
 * <p>WHY pas {@code management.endpoint.health.cache.time-to-live} : ce reglage porte sur une
 * operation de lecture <b>sans parametre</b>, donc il couvre {@code /actuator/health} mais pas
 * {@code /actuator/health/readiness}, qui passe un selecteur — or c'est exactement l'URL qu'un
 * orchestrateur appelle toutes les quelques secondes. Le cache doit donc etre dans
 * l'indicateur.
 *
 * <p>Le prix est une latence de detection : une panne survenue juste apres un sondage est vue
 * jusqu'a {@code ttl} plus tard. C'est pourquoi la valeur par defaut (5 s) est inferieure a
 * l'intervalle de collecte de Prometheus (10 s) : le cache ne doit jamais faire manquer un
 * point de mesure.
 */
public class CachedHealthIndicator implements HealthIndicator {

    private final HealthIndicator delegue;
    private final Duration ttl;
    private final AtomicReference<Verdict> dernier = new AtomicReference<>();

    public CachedHealthIndicator(HealthIndicator delegue, Duration ttl) {
        this.delegue = delegue;
        this.ttl = ttl;
    }

    @Override
    public Health health() {
        if (ttl.isZero() || ttl.isNegative()) {
            return delegue.health();
        }
        long maintenant = System.nanoTime();
        Verdict connu = dernier.get();
        if (connu != null && maintenant - connu.instantNanos() < ttl.toNanos()) {
            return connu.sante();
        }
        // Pas de verrou : deux sondages simultanes au pire interrogent le broker deux fois, ce
        // qui est moins couteux qu'un verrou tenu pendant un aller-retour reseau — et un verrou
        // ferait attendre la sonde de sante derriere l'appel qu'elle est censee surveiller.
        Health frais = delegue.health();
        dernier.set(new Verdict(frais, maintenant));
        return frais;
    }

    private record Verdict(Health sante, long instantNanos) {
    }
}
