package com.formation.eda.order.domain;

/**
 * L'histoire d'un agregat ne permet pas de reconstruire son etat : trou dans les sequences, type
 * d'evenement inconnu, transition impossible, payload illisible.
 *
 * <p><b>WHY lever plutot que replier ce qu'on peut.</b> C'est le mode de panne propre a l'event
 * sourcing : un repli qui ignore ce qu'il ne comprend pas rend un etat <b>plausible et faux</b> —
 * une commande livree depuis une heure s'affiche « en attente de paiement » — sans une erreur et
 * sans un log. Le modele qui stocke un etat n'a pas ce probleme, parce qu'il n'a rien a
 * reconstruire. Ici, mieux vaut ne pas repondre que repondre faux.
 *
 * <p>Ce n'est donc <b>pas</b> une panne transitoire : la reessayer donnera le meme resultat. Un
 * appelant qui la recoit depuis un listener doit la traiter comme definitive.
 */
public class CorruptedHistoryException extends RuntimeException {

    public CorruptedHistoryException(String message) {
        super(message);
    }

    public CorruptedHistoryException(String message, Throwable cause) {
        super(message, cause);
    }
}
