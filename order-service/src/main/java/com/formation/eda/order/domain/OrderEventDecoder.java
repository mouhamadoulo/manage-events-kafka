package com.formation.eda.order.domain;

import com.formation.eda.events.DomainEvent;

/**
 * Transforme une ligne d'histoire en evenement du contrat.
 *
 * <p><b>WHY un port et non un appel direct a Jackson depuis l'agregat.</b> Le repli est une regle
 * de domaine — quel evenement fait passer la commande dans quel etat — et il doit pouvoir se
 * tester sans serialisation, sans mapper et sans Spring. Mettre la deserialisation derriere cette
 * interface est ce qui permet a {@code OrderTest} de n'eprouver que les regles.
 *
 * <p>C'est aussi ici que vivra l'upcasting de P8-T8 : relire une histoire ecrite par une version
 * anterieure du code est une affaire de decodage, pas de repli.
 */
@FunctionalInterface
public interface OrderEventDecoder {

    /**
     * @throws CorruptedHistoryException si le type stocke est inconnu, ou le payload illisible.
     *         <b>Jamais {@code null}</b> : rendre « rien » ferait sauter l'evenement, et un
     *         evenement saute produit un etat plausible et faux.
     */
    DomainEvent decode(OrderEventRecord record);
}
