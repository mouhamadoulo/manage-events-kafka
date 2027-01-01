package com.formation.eda.order.api;

import org.springframework.security.oauth2.jwt.Jwt;

import java.util.regex.Pattern;

/**
 * L'identite de l'appelant, tiree de son jeton (P12-T8).
 *
 * <p>WHY une classe a part plutot que la meme methode dans chaque controleur : les deux cotes de
 * CQRS en ont besoin — l'ecriture pour savoir AU NOM DE QUI commander, la lecture pour savoir A QUI
 * la commande appartient — et deux copies de la meme regle finissent par diverger sans que rien ne
 * le signale. Ce depot a deja paye ce defaut sur les scripts de topics et sur les headers de
 * contrat : une declaration parallele « marche » des deux cotes jusqu'au jour ou l'une des deux est
 * modifiee seule.
 *
 * <p>Le sujet est contraint de FORME et pas seulement de presence. Un jeton peut etre parfaitement
 * signe et porter un sujet inexploitable : vide, demesure, ou contenant un saut de ligne — et dans
 * ce depot une ligne de journal sert de PREUVE (§6.6), donc un sujet qui fabrique sa propre ligne
 * de trace falsifie l'evidence. C'est le meme raisonnement que pour le {@code sku} en P9-T4, et le
 * meme alphabet.
 */
final class CallerIdentity {

    /** Meme alphabet que le {@code sku} : voir {@code PlaceOrderRequest.Line}, et P9-T4. */
    private static final Pattern SUBJECT_SHAPE = Pattern.compile("[A-Za-z0-9._-]+");

    private static final int MAX_LENGTH = 64;

    private CallerIdentity() {
    }

    /**
     * Rend le {@code customerId} de l'appelant, ou leve.
     *
     * <p>WHY accepter un {@code caller} nul ici alors que la chaine de filtres exige deja un jeton :
     * la regle d'autorisation et ce code ne sont pas le meme fichier, et une route ouverte par
     * erreur arriverait ici avec un principal absent. Lever plutot que de deriver un identifiant
     * vide est ce qui fait que l'erreur reste une erreur, au lieu de devenir une commande au nom de
     * personne — ou, pire cote lecture, une comparaison d'appartenance entre deux chaines vides,
     * qui serait VRAIE.
     */
    static String customerIdOf(Jwt caller) {
        if (caller == null) {
            throw new MalformedTokenException("aucun jeton sur une route qui en exige un");
        }
        String subject = caller.getSubject();
        if (subject == null || subject.isBlank() || subject.length() > MAX_LENGTH
                || !SUBJECT_SHAPE.matcher(subject).matches()) {
            throw new MalformedTokenException(
                    "le sujet du jeton n'est pas un identifiant de client exploitable");
        }
        return subject;
    }

    /** Un jeton valide mais inexploitable est un 403, pas un 400 : le client n'y peut rien. */
    static final class MalformedTokenException extends RuntimeException {
        MalformedTokenException(String message) {
            super(message);
        }
    }
}
