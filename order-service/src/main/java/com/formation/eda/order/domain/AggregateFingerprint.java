package com.formation.eda.order.domain;

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * L'empreinte de la <b>forme</b> d'un agregat, derivee de sa definition (P8-T7).
 *
 * <p><b>LE PROBLEME QU'ELLE RESOUT.</b> Une photographie d'agregat fige sa structure, pas seulement
 * ses valeurs. Ajouter un champ a {@link Order} rend donc toutes les photos anterieures
 * silencieusement fausses : le champ arrive a {@code null}, et les evenements qui l'auraient
 * renseigne sont precisement ceux que la photo fait sauter. <b>Une photo perimee est pire que pas de
 * photo du tout</b> — sans cache, le repli integral donne la bonne reponse ; avec un cache perime,
 * il donne une mauvaise reponse sans une erreur et sans un log.
 *
 * <p><b>POURQUOI UNE EMPREINTE DERIVEE, ET NON UN NUMERO DE VERSION.</b> La forme evidente serait
 * {@code static final int SNAPSHOT_VERSION = 1} avec un commentaire « a incrementer quand Order
 * change ». Ce depot a deja paye exactement cela : une constante accompagnee d'un commentaire « doit
 * rester egale a » est un invariant <b>non verifie</b> qui se presente comme une verification
 * (CLAUDE.md §5, le cas {@code LISTENED_STAGES}). Le jour ou quelqu'un ajoute un champ sans
 * incrementer le numero, le controle passe au vert <b>et</b> les photos perimees sont servies — soit
 * le pire des deux mondes. Ici l'empreinte est <b>derivee de la source de verite</b> : les
 * composants du record. Ajouter, retirer, renommer ou retyper un champ la change tout seul, et
 * toutes les photos d'avant deviennent inutilisables sans que personne n'ait eu a y penser.
 *
 * <p><b>Pourquoi la descente est recursive.</b> Une empreinte de surface ne verrait pas
 * {@code OrderLine} gagner un champ : {@code Order.lines} resterait « une liste de OrderLine », et
 * les photos garderaient l'ancienne forme des lignes. La descente traverse donc les records et les
 * enums rencontres — un constante d'enum <b>renommee</b> casse une photo aussi surement qu'un champ.
 * descente entre donc DANS les arguments generiques, et ne se contente pas de leur nom : le texte
 * {@code java.util.List<...OrderLine>} n'aurait pas bouge.
 *
 * <p><b>Ce que l'empreinte ne couvre PAS, et c'est une limite a connaitre</b> : un changement de
 * <i>sens</i> a forme constante. Renommer {@code totalAmount} en {@code netAmount} se voit ; decider
 * que {@code totalAmount} devient hors taxes ne se voit pas. Un tel changement reste a traiter a la
 * main, en vidant la table — ce qui est sans risque, puisque c'est un cache.
 */
public final class AggregateFingerprint {

    private AggregateFingerprint() {
    }

    /**
     * @return une empreinte stable de la forme de {@code type}, en hexadecimal
     */
    public static String of(Class<?> type) {
        return Integer.toHexString(describe(type, new HashSet<>()).hashCode());
    }

    private static String describe(java.lang.reflect.Type type, Set<Class<?>> visited) {
        // Un type parametre : descendre DANS ses arguments, et non se contenter de leur nom.
        // C'est ce qui fait qu'OrderLine gagnant un champ change l'empreinte d'Order — le texte
        // « java.util.List<...OrderLine> » n'aurait pas bouge, et les photos auraient garde
        // l'ancienne forme des lignes sans que rien ne le signale.
        if (type instanceof java.lang.reflect.ParameterizedType parameterized) {
            StringBuilder arguments = new StringBuilder();
            for (java.lang.reflect.Type argument : parameterized.getActualTypeArguments()) {
                arguments.append(describe(argument, visited)).append(',');
            }
            return describe(parameterized.getRawType(), visited) + '<' + arguments + '>';
        }
        if (!(type instanceof Class<?> raw)) {
            // Variable de type, joker, tableau generique : leur nom est tout ce dont on dispose.
            return type.getTypeName();
        }
        return describeClass(raw, visited);
    }

    private static String describeClass(Class<?> type, Set<Class<?>> visited) {
        if (!visited.add(type)) {
            // Un type deja decrit plus haut dans la descente : le nommer suffit, et cela arrete la
            // recursion sur un graphe cyclique. Sans ce garde-fou, un agregat qui se refererait
            // lui-meme ferait deborder la pile au DEMARRAGE, pas au test.
            return type.getName() + "{...}";
        }
        if (type.isEnum()) {
            List<String> constants = new ArrayList<>();
            for (Object constant : type.getEnumConstants()) {
                constants.add(((Enum<?>) constant).name());
            }
            return type.getName() + constants;
        }
        if (!type.isRecord()) {
            // Un type feuille (String, BigDecimal, Instant...) : son nom est toute sa forme, de
            // notre point de vue. Descendre dans les champs prives de la bibliotheque standard
            // ferait dependre l'empreinte de la version du JDK.
            return type.getName();
        }

        StringBuilder description = new StringBuilder(type.getName()).append('(');
        for (RecordComponent component : type.getRecordComponents()) {
            // getGenericType() et non getType() : l'erasure rendrait List<OrderLine> et
            // List<String> identiques.
            description.append(component.getName()).append(':')
                    .append(describe(component.getGenericType(), visited))
                    .append(';');
        }
        return description.append(')').toString();
    }
}
