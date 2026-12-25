package com.formation.eda.order.api;

import com.formation.eda.order.application.ProjectionRebuildService;
import com.formation.eda.order.application.ProjectionRebuildService.RebuildReport;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Reconstruction de la projection de lecture (P8-T6).
 *
 * <p><b>POST, et jamais GET.</b> Cet appel purge une table. Un {@code GET} qui mute est
 * declenchable par une simple balise {@code <img src="...">} sur n'importe quelle page ouverte dans
 * un navigateur de cette machine — sans formulaire, sans script, et sans qu'aucune protection CSRF
 * classique ne couvre le GET. Le depot a deja corrige exactement cela sur {@code /stats/reset}
 * (P7), et un test tient les deux moities ici : que le POST repond, et que le GET est refuse.
 *
 * <p><b>CE ENDPOINT N'EST PAS AUTHENTIFIE, et il est destructeur.</b> Il efface la projection
 * entiere avant de la reconstruire. Inscrit a l'inventaire de <b>P12-T9</b> comme les cinq autres
 * endpoints d'ecriture du depot. Ce qui limite la portee en attendant :
 * <ul>
 *   <li>le service est lie au <b>loopback</b> (CLAUDE.md §1) ;
 *   <li>la purge et la reconstruction sont dans <b>une seule transaction</b>, donc un appel abusif
 *       ne laisse jamais la projection vide — au pire il la reecrit a l'identique ;
 *   <li>borne dure a {@value com.formation.eda.order.application.ProjectionRebuildService#MAX_AGGREGATES_PER_REBUILD}
 *       agregats par appel, et <b>au-dela la reconstruction est refusee sans rien purger</b>.
 * </ul>
 * Ce qui ne la limite pas : repete en boucle, cet appel est une charge de lecture et d'ecriture
 * proportionnelle a toute l'histoire. C'est une nuisance locale, pas une perte de donnees — la
 * projection ne contient rien qui ne soit derive de {@code order_events}.
 */
@RestController
@RequestMapping("/admin/projections")
public class ProjectionAdminController {

    private final ProjectionRebuildService rebuildService;

    public ProjectionAdminController(ProjectionRebuildService rebuildService) {
        this.rebuildService = rebuildService;
    }

    /**
     * Purge la projection {@code order_summary} et la reconstruit depuis l'event store.
     *
     * <p>WHY le rapport du service est rendu tel quel, alors que {@code GET /orders/{id}} passe par
     * un type d'API dedie : la raison de ce decouplage-la etait que la projection suit le domaine
     * et que le contrat HTTP ne doit pas en dependre. Ici, {@code RebuildReport} n'est pas un type
     * du domaine — c'est le resultat de cette operation, defini pour elle. Le recopier n'ajouterait
     * qu'une indirection.
     */
    @PostMapping("/order-summary/rebuild")
    public RebuildReport rebuildOrderSummary() {
        return rebuildService.rebuildAll();
    }

    /**
     * 409 et non 500 : l'event store depasse la borne de reconstruction. Le service va bien, c'est
     * l'etat du systeme qui ne permet pas l'operation — et <b>rien n'a ete purge</b>. Un 500 dirait
     * « mon service a un bug » et laisserait croire a un etat indetermine.
     */
    @ExceptionHandler(IllegalStateException.class)
    public ProblemDetail onRebuildRefused(IllegalStateException exception) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.CONFLICT);
        problem.setTitle("Reconstruction refusee");
        problem.setDetail(exception.getMessage());
        return problem;
    }
}
