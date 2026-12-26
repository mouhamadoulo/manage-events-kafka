package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.OrderEventUpcaster;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code OrderPlaced} v1 &rarr; v2 : ajoute le canal, inconnu par construction (P8-T8).
 *
 * <p><b>LE DEFAUT EST UN MENSONGE QU'IL FAUT CHOISIR EN CONSCIENCE.</b> Une commande ecrite avant
 * la v2 n'a pas « le canal web » : elle n'a <b>aucune information</b> de canal. Poser
 * {@link OrderChannel#WEB} serait confortable — c'est le canal majoritaire, les tableaux de bord
 * resteraient jolis — et fabriquerait une donnee que personne n'a observee. Le jour ou quelqu'un
 * comptera les commandes par canal, tout le passe gonflerait le web sans qu'aucune ligne de code ne
 * mente visiblement. {@link OrderChannel#UNKNOWN} dit la verite, et un rapport qui l'affiche pose la
 * bonne question a celui qui le lit.
 *
 * <p>C'est la question a se poser pour chaque champ ajoute : <i>le defaut est-il ce qui etait vrai,
 * ou ce qui est commode&nbsp;?</i> Quand les deux different, le defaut honnete est une valeur qui
 * signale l'absence — et il faut que le modele en ait une, ce qui se decide au moment d'ajouter le
 * champ, pas apres.
 *
 * <p><b>L'enveloppe est mise a jour avec le payload.</b> Sans cela, la chaine d'upcasting bouclerait
 * : la version lue resterait 1, et le meme upcaster serait choisi a l'infini. La version portee par
 * l'enveloppe est l'etat de la transformation, pas une decoration.
 */
public class OrderPlacedV1ToV2Upcaster implements OrderEventUpcaster {

    @Override
    public String eventType() {
        return OrderPlaced.TYPE;
    }

    @Override
    public int from() {
        return 1;
    }

    @Override
    public ObjectNode upcast(ObjectNode payload) {
        payload.put("channel", OrderChannel.UNKNOWN.name());
        ObjectNode envelope = (ObjectNode) payload.get("envelope");
        envelope.put("version", from() + 1);
        return payload;
    }
}
