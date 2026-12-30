package com.formation.eda.kafka.health;

import org.springframework.boot.health.contributor.Status;

/**
 * Le statut {@code DEGRADED} : le service fonctionne, mais il ne tient pas sa promesse (P11-T6).
 *
 * <h2>Pourquoi un statut de plus plutot que {@code DOWN}</h2>
 *
 * <p>{@code DOWN} est une instruction, pas une description : il retire le service du service, et
 * sur un orchestrateur il fait redemarrer le conteneur. Or les deux pannes mesurees ici — du
 * retard de consommation, une outbox engorgee — ne se reparent <b>pas</b> par un redemarrage,
 * et celui-ci les AGGRAVE : redemarrer un consumer provoque un rebalance, pendant lequel plus
 * personne ne consomme sa partition ; et la file d'outbox vit en base, donc le redemarrage ne
 * la vide pas, il interrompt seulement celui qui la vidait. Rendre {@code DOWN} sur ces deux
 * faits fabriquerait une boucle : retard, redemarrage, plus de retard.
 *
 * <p>{@code UP} seul ne convient pas non plus — il faut que la chose se VOIE. D'ou un statut
 * intermediaire, que le mapper HTTP par defaut laisse en <b>200</b> (ses seules correspondances
 * sont {@code DOWN} et {@code OUT_OF_SERVICE} vers 503, verifie au bytecode) : lisible par un
 * humain et par une supervision, sans declencher d'automatisme.
 *
 * <h2>Le piege qui rend ce fichier necessaire</h2>
 *
 * <p>{@code SimpleStatusAggregator.getAggregateStatus} vaut exactement
 * {@code stream().filter(this::contains).min(comparator).orElse(UNKNOWN)}, et {@code contains}
 * teste l'appartenance a {@code management.endpoint.health.status.order}. Un statut absent de
 * cette liste est donc <b>ecarte de l'agregation</b> : il ne fait pas descendre le statut
 * global, et s'il est le seul present, le groupe entier devient {@code UNKNOWN}. Le champ reste
 * visible dans le detail du contributeur, donc le defaut se lit comme « l'agregation ignore mon
 * indicateur », jamais comme « j'ai oublie une ligne de configuration ».
 */
public final class DegradedStatus {

    /** Le code, repete dans {@code management.endpoint.health.status.order} des six services. */
    public static final String CODE = "DEGRADED";

    public static final Status DEGRADED = new Status(CODE,
            "Le service fonctionne mais ne tient pas sa promesse : un redemarrage n'y changerait rien.");

    private DegradedStatus() {
    }
}
