package com.formation.eda.kafka.outbox;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Voir les lignes d'outbox condamnées, et en reprendre une.
 *
 * <p>Jumeau de {@code /admin/dlt} côté outbox : la DLT a son rejeu depuis la phase 6, la
 * quarantaine n'avait rien. Deux routes, et l'ordre compte — on <b>regarde</b> avant de
 * reprendre, parce qu'une reprise republie un événement métier.
 *
 * <p><b>Les codes de retour sont le contenu de cette classe.</b> Un refus n'est pas une erreur du
 * client : la requête est bien formée, c'est l'<b>état</b> qui l'interdit, d'où {@code 409}. Une
 * ligne absente est un {@code 404}. Et une reprise effective est un {@code 200} qui rend ce qui a
 * été défait, cause comprise — la colonne {@code last_error} étant effacée, le rapport est le
 * seul endroit, avec le journal, où elle survit.
 *
 * <p><b>Limite assumée, comme {@code /admin/dlt/replay}</b> : aucune authentification. Ce
 * endpoint republie des événements métier sur simple appel, et sa seule protection est le bind
 * loopback de CLAUDE.md §1. P12-T8 porte ce sujet pour les endpoints de ce dépôt.
 */
@RestController
@RequestMapping("/admin/outbox")
public class OutboxAdminController {

    private final OutboxRequeueService requeueService;

    public OutboxAdminController(OutboxRequeueService requeueService) {
        this.requeueService = requeueService;
    }

    /** Le corps de la demande de reprise. Un identifiant, et rien d'autre. */
    public record RequeueBody(Long id) {
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> onInvalidRequest(IllegalArgumentException e) {
        return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
    }

    /** Ce qui est en quarantaine, le plus anciennement condamné d'abord. */
    @GetMapping("/quarantined")
    public List<OutboxRowState> quarantined(@RequestParam(defaultValue = "20") int limit) {
        return requeueService.quarantined(limit);
    }

    @PostMapping("/requeue")
    public ResponseEntity<OutboxRequeueService.RequeueReport> requeue(
            @RequestBody RequeueBody body) {
        if (body == null || body.id() == null) {
            throw new IllegalArgumentException("id est obligatoire");
        }

        OutboxRequeueService.RequeueReport rapport = requeueService.requeue(body.id());
        // WHY 409 et non 400 pour un refus : « pas en quarantaine », « deja publiee » et
        // « sequence sous la marque » decrivent un ETAT qui interdit l'action, pas une requete
        // malformee. Les confondre en 400 ferait chercher l'erreur dans l'appel.
        HttpStatus statut = switch (rapport.outcome()) {
            case REQUEUED -> HttpStatus.OK;
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case CONFLICT -> HttpStatus.CONFLICT;
        };
        return ResponseEntity.status(statut).body(rapport);
    }
}
