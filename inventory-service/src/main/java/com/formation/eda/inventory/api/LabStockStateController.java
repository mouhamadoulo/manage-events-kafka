package com.formation.eda.inventory.api;

import com.formation.eda.inventory.application.PublishStockStateService;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Amorcage du topic d'etat du stock, a la demande (P9-T10). <b>Profil {@code lab} uniquement.</b>
 *
 * <p>Un amorcage n'est declenche par aucun evenement : quelqu'un le demande, apres avoir cree le
 * topic compacte ou apres l'avoir purge. Il lui faut donc un declencheur, et un endpoint est le
 * plus simple qui soit verifiable a la main.
 *
 * <p><b>Pourquoi le profil {@code lab} et non un endpoint ouvert.</b> C'est une ecriture dans un
 * topic metier, sans authentification (toute l'infra locale est en PLAINTEXT, CLAUDE.md §1). En
 * production ce serait une operation d'exploitation — authentifiee, journalisee, probablement
 * reservee a une procedure de reprise — et surement pas une route disponible en permanence. Le
 * profil le dit a l'endroit ou quelqu'un serait tente de s'en servir.
 *
 * <p>Rend le nombre d'articles publies : un amorcage qui ne publie rien sur une base peuplee est
 * un defaut, et c'est le seul chiffre qui le montre.
 */
@RestController
@RequestMapping("/lab/inventory/state")
@Profile("lab")
public class LabStockStateController {

    private final PublishStockStateService service;

    public LabStockStateController(PublishStockStateService service) {
        this.service = service;
    }

    @PostMapping("/snapshot")
    public Map<String, Object> snapshot() {
        int published = service.publishSnapshot();
        return Map.of("published", published);
    }
}
