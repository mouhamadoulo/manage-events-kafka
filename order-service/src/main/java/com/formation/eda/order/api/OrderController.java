package com.formation.eda.order.api;

import com.formation.eda.kafka.outbox.EventPublisher;

import com.formation.eda.order.application.PlaceOrderService;
import com.formation.eda.order.application.PlaceOrderService.PlacedOrder;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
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
    public PlaceOrderResponse placeOrder(@Valid @RequestBody PlaceOrderRequest request) {
        PlacedOrder placed = placeOrderService.placeOrder(
                request.customerId(),
                request.toOrderLines(),
                request.currencyOrDefault(),
                request.channelOrUnknown());
        return PlaceOrderResponse.from(placed);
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
