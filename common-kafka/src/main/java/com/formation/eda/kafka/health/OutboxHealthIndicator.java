package com.formation.eda.kafka.health;

import com.formation.eda.kafka.outbox.OutboxRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * L'outbox s'ecoule-t-elle (P11-T6).
 *
 * <h2>Trois chiffres, parce qu'un seul ment</h2>
 *
 * <p>Le <b>nombre</b> de lignes en attente ne distingue pas une rafale d'une panne : mille lignes
 * ecrites a l'instant s'ecouleront au prochain tour de polling, une seule ligne vieille d'une
 * heure dit que plus personne ne publie. D'ou l'<b>age</b> de la plus vieille. Et la
 * <b>quarantaine</b> est un troisieme fait, de nature differente : ces lignes-la ne partiront
 * jamais sans intervention, donc leur nombre ne baissera pas tout seul.
 *
 * <h2>Pourquoi DEGRADED et non DOWN</h2>
 *
 * <p>La file vit en base. Un redemarrage ne la vide pas : il interrompt celui qui la vidait, et
 * sur un {@code @Scheduled} a delai fixe il recommence le tour en cours. Cf. {@link DegradedStatus}.
 *
 * <p>Cas limite assume : une outbox <b>vide</b> rend {@code UP}. Elle est indiscernable d'un
 * service qui n'ecrit plus rien — mais ce fait-la n'appartient pas a l'outbox, et le confondre
 * ferait repondre {@code DEGRADED} a tout service au repos.
 */
public class OutboxHealthIndicator implements HealthIndicator {

    private final OutboxRepository outbox;
    private final long maxPending;
    private final Duration maxOldestAge;

    public OutboxHealthIndicator(OutboxRepository outbox, long maxPending, Duration maxOldestAge) {
        this.outbox = outbox;
        this.maxPending = maxPending;
        this.maxOldestAge = maxOldestAge;
    }

    @Override
    public Health health() {
        try {
            long enAttente = outbox.pendingCount();
            long enQuarantaine = outbox.quarantinedCount();
            double ageSecondes = outbox.oldestPendingAgeSeconds();

            List<String> griefs = new ArrayList<>();
            if (enAttente > maxPending) {
                griefs.add("en attente " + enAttente + " > " + maxPending);
            }
            if (ageSecondes > maxOldestAge.toSeconds()) {
                griefs.add("plus vieille ligne " + Math.round(ageSecondes) + " s > "
                        + maxOldestAge.toSeconds() + " s");
            }
            if (enQuarantaine > 0) {
                // WHY des la premiere : une ligne n'arrive en quarantaine que sur un echec
                // DEFINITIF (payload hors contrat, type inconnu, record trop gros) — depuis
                // P11-T7, un echec transitoire reporte la ligne au lieu de la condamner. Ce
                // n'est donc pas un retard, c'est un evenement qui ne partira plus sans
                // intervention.
                griefs.add("quarantaine " + enQuarantaine);
            }
            Health.Builder verdict = griefs.isEmpty()
                    ? Health.up()
                    : Health.status(DegradedStatus.DEGRADED).withDetail("reasons", griefs);
            return verdict
                    .withDetail("pending", enAttente)
                    .withDetail("quarantined", enQuarantaine)
                    .withDetail("oldestPendingAgeSeconds", Math.round(ageSecondes))
                    .withDetail("maxPending", maxPending)
                    .withDetail("maxOldestAgeSeconds", maxOldestAge.toSeconds())
                    .build();
        } catch (RuntimeException echec) {
            // La base inaccessible est une vraie panne du service, et elle n'a pas d'autre
            // indicateur ici : contrairement au broker, aucun autre contributeur ne la dira.
            return Health.down()
                    .withDetail("error", echec.getClass().getSimpleName() + ": " + echec.getMessage())
                    .build();
        }
    }
}
