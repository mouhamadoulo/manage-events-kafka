package com.formation.eda.order.api;

import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Le cote LECTURE de l'API (P8-T5) : {@code GET /orders/{id}}, servi par la projection.
 *
 * <p><b>WHY un controleur separe de {@link OrderController}</b>, qui sert pourtant le meme chemin :
 * les deux cotes n'ont aucune dependance commune. L'ecriture connait {@code PlaceOrderService},
 * la lecture ne connait que {@code OrderSummaryStore} — et c'est verifiable. Les fondre en une
 * classe reunirait les deux jeux de dependances, et le garde-fou « la lecture ne touche pas
 * l'event store » n'aurait plus rien a garder : il suffirait qu'un champ existe pour qu'il soit a
 * portee de main. La separation de CQRS n'est pas seulement conceptuelle, elle se cable.
 *
 * <p><b>L'IDOR est ferme depuis P12-T8</b> (CWE-639, signale par la revue de securite de P8-T5
 * puis a nouveau par celle de P8-T10) : ce endpoint rendait n'importe quelle commande a quiconque
 * en connaissait l'identifiant, {@code customerId} compris. Il ne l'etait pas plus tot parce qu'il
 * n'y avait <b>aucune identite d'appelant</b> a comparer — filtrer sur un {@code customerId} lu
 * dans un en-tete ou un parametre aurait ete pire que rien, une autorisation que le client choisit
 * lui-meme n'en etant pas une, et elle aurait donne l'apparence d'un controle. C'est le jeton qui
 * rend la correction possible, donc elle appartenait a cette tache-la et pas a une autre.
 *
 * <p>Et elle se glisse <b>sans changer le contrat</b>, comme annonce : le 404 ci-dessous est deja
 * ambigu <b>par conception</b>, donc rendre le <b>meme</b> 404 pour la commande d'autrui ne revele
 * pas son existence. Un 403 la revelerait — il dirait « cette commande existe, elle n'est pas a
 * vous », ce qui est exactement l'information qu'un IDOR cherche a obtenir.
 *
 * <p><b>Ce controleur ne lit JAMAIS l'event store</b>, et pas seulement parce qu'il n'en a pas
 * besoin : rejouer une histoire a chaque {@code GET} rendrait le temps de reponse proportionnel a
 * la longueur de cette histoire — c'est-a-dire croissant pour toujours, et sur le chemin le plus
 * frequent. C'est la raison d'etre de la projection, et {@code OrderQueryControllerIsolationTest}
 * le derive de la classe compilee plutot que de ce paragraphe.
 */
@RestController
@RequestMapping("/orders")
public class OrderQueryController {

    private final OrderSummaryStore summaries;

    public OrderQueryController(OrderSummaryStore summaries) {
        this.summaries = summaries;
    }

    /**
     * Rend la projection d'une commande, ou 404.
     *
     * <p><b>Le 404 ne tranche pas, et c'est le point le plus important de ce fichier.</b> Le client
     * vient peut-etre de recevoir un {@code 202} sur son {@code POST} : sa commande existe, est
     * durable, et la lecture ne le sait pas encore. « Cette commande n'existe pas » et « la lecture
     * n'a pas encore rattrape l'ecriture » donnent ici la <b>meme</b> reponse, et le cote lecture
     * ne peut pas les distinguer — par construction, puisqu'il ne consulte pas l'event store.
     *
     * <p>WHY ne pas aller le demander a l'event store pour lever l'ambiguite, ce qui serait facile :
     * cela recouplerait les deux cotes que cette phase separe, ferait dependre le chemin de lecture
     * du chemin d'ecriture, et mettrait sur le GET le plus frequent — celui qui ne trouve rien, donc
     * celui que l'on repete — la lecture la plus chere. Le detail du {@code ProblemDetail} enonce
     * donc les deux possibilites au lieu d'en choisir une. Dire « je ne sais pas » est plus utile
     * au client qu'une certitude inventee : il sait, lui, s'il vient de poster.
     *
     * <p>WHY pas de {@code Retry-After} : il promettrait un delai au bout duquel la commande serait
     * la, ce qu'aucune des deux causes possibles ne permet d'affirmer. Une commande qui n'existe
     * pas n'apparaitra jamais.
     */
    @GetMapping("/{orderId}")
    public OrderSummaryResponse findOrder(@PathVariable String orderId,
                                          @AuthenticationPrincipal Jwt caller) {
        String callerId = CallerIdentity.customerIdOf(caller);
        OrderSummary summary = summaries.find(orderId)
                .orElseThrow(() -> new OrderNotProjectedException(orderId));

        // WHY la MEME exception, et non un 403 : voir le javadoc de classe. Le statut est la seule
        // chose que l'appelant observe, donc c'est lui qui fuit ou ne fuit pas — et « absente » et
        // « pas a vous » doivent etre indiscernables. Le prix a payer est reel : le detail du
        // ProblemDetail enonce alors deux causes possibles alors qu'il y en a trois, et c'est
        // assume. Ne jamais journaliser le rapprochement non plus ; une trace « customer-A a
        // demande la commande de customer-B » serait le meme aveu, par un autre canal.
        if (!callerId.equals(summary.customerId())) {
            throw new OrderNotProjectedException(orderId);
        }
        return OrderSummaryResponse.from(summary);
    }

    /**
     * WHY ce handler est recopie depuis {@link OrderController} : un {@code @ExceptionHandler} est
     * LOCAL a son controleur, donc le meme type leve par deux controleurs a besoin de deux
     * handlers. Sans celui-ci, un jeton au sujet inexploitable sortirait d'ici en 500 — et le
     * 500 serait mis au compte du service alors que la requete est en faute.
     */
    @ExceptionHandler(CallerIdentity.MalformedTokenException.class)
    @ResponseStatus(HttpStatus.FORBIDDEN)
    public ProblemDetail onMalformedToken(CallerIdentity.MalformedTokenException exception) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.FORBIDDEN);
        problem.setTitle("Jeton inexploitable");
        problem.setDetail(exception.getMessage());
        return problem;
    }

    /**
     * WHY un {@code @ExceptionHandler} local plutot qu'une {@code ErrorResponseException} levee
     * telle quelle : c'est la forme deja en place dans {@link OrderController}, et c'est elle qui
     * garantit que le <b>corps</b> de la reponse porte le {@code ProblemDetail}. Une
     * {@code ErrorResponseException} nue donne bien le statut, mais son corps depend d'un
     * {@code @ControllerAdvice} que ce service n'a pas — le client recevrait un 404 muet, donc
     * exactement l'ambiguite que ce detail existe pour lever a moitie.
     */
    @ExceptionHandler(OrderNotProjectedException.class)
    public ProblemDetail onAbsentOrder(OrderNotProjectedException exception) {
        ProblemDetail problem = ProblemDetail.forStatus(HttpStatus.NOT_FOUND);
        problem.setTitle("Commande absente de la projection");
        problem.setDetail(("Aucune projection pour la commande %s : soit elle n'existe pas, "
                + "soit la lecture n'a pas encore rattrape l'ecriture. Le cote lecture ne peut pas "
                + "distinguer les deux.").formatted(exception.orderId()));
        return problem;
    }

    /** Interne a la couche API : l'absence de projection n'est pas un fait du domaine. */
    static final class OrderNotProjectedException extends RuntimeException {

        private final String orderId;

        OrderNotProjectedException(String orderId) {
            super("aucune projection pour " + orderId);
            this.orderId = orderId;
        }

        String orderId() {
            return orderId;
        }
    }
}
