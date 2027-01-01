package com.formation.eda.order.api;

import com.formation.eda.kafka.outbox.EventPublisher;

import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.application.PlaceOrderService.PlacedOrder;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final PlaceOrderService placeOrderService;

    public OrderController(PlaceOrderService placeOrderService) {
        this.placeOrderService = placeOrderService;
    }

    /**
     * 202 Accepted, et non 201 Created.
     *
     * <p>Rien n'a ete cree que le client puisse aller lire : la commande vient d'etre
     * <b>acceptee</b> et publiee. Elle sera traitee par d'autres services, plus tard. Repondre
     * 201 laisserait croire a une ressource immediatement coherente, ce que la coherence a
     * terme ne permet pas de promettre.
     */
    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PlaceOrderResponse placeOrder(@Valid @RequestBody PlaceOrderRequest request,
                                         @AuthenticationPrincipal Jwt caller) {
        PlacedOrder placed = placeOrderService.placeOrder(
                CallerIdentity.customerIdOf(caller),
                request.toRequestedLines(),
                request.currencyOrDefault(),
                request.channelOrUnknown());
        return PlaceOrderResponse.from(placed);
    }

    /**
     * L'identite du client, etablie par le jeton (P12-T8).
     *
     * <p>WHY valider la forme du sujet alors que le jeton est signe par nous : une signature
     * prouve l'origine, pas la forme. Ce sujet devient le {@code customerId} de la commande,
     * donc la cle de partition de {@code shop.fraud.events.v1}, une colonne de trois tables et
     * une valeur journalisee par cinq services. Un jeton mal emis — un sujet vide, ou portant un
     * saut de ligne — ne doit pas se propager jusque-la ; et il vaut mieux l'apprendre ici, sur
     * un 403, que dans un journal de production.
     *
     * <p>{@code caller == null} n'arrive que si cette route devenait {@code permitAll} : la
     * chaine de filtres refuse un appel sans jeton en 401 avant d'atteindre ce controleur. Le
     * test est la pour que le jour ou quelqu'un ouvre la route, l'echec soit franc et non une
     * commande au nom de {@code null}.
     */
    @ExceptionHandler(CallerIdentity.MalformedTokenException.class)
    @ResponseStatus(HttpStatus.FORBIDDEN)
    public ProblemDetail onMalformedToken(CallerIdentity.MalformedTokenException exception) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.FORBIDDEN);
        problem.setTitle("Jeton inexploitable");
        problem.setDetail(exception.getMessage());
        return problem;
    }

    /*
     * Le handler qui rendait 503 sur EventPublicationFailedException a ete retire en phase 5.
     *
     * WHY: il n'est plus atteignable depuis ce chemin. POST /orders ne publie plus — il ecrit
     * l'etat et l'evenement dans une seule transaction, et la publication a lieu plus tard,
     * dans le publisher de l'outbox, ou un echec ne concerne aucun client HTTP. Un echec
     * d'ECRITURE, lui, est un 500 : la base est la ressource dont ce service depend, et son
     * indisponibilite n'est pas quelque chose que le client peut contourner en reessayant
     * immediatement.
     *
     * Le 503 vivait ici parce que la publication etait synchrone. C'est precisement ce que
     * l'outbox a supprime.
     */

    @ExceptionHandler(IllegalArgumentException.class)
    public ProblemDetail onInvalidOrder(IllegalArgumentException exception) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.BAD_REQUEST);
        problem.setTitle("Commande invalide");
        problem.setDetail(exception.getMessage());
        return problem;
    }
}
