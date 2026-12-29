package com.formation.eda.analytics.infrastructure.stream;

/**
 * Neutralise une valeur venue d'un evenement avant de la journaliser.
 *
 * <p><b>Le probleme.</b> Un {@code sku} n'est contraint, a l'entree de {@code POST /orders}, que
 * par {@code @NotBlank @Size(max = 64)}, et le JSON Schema d'{@code OrderPlaced} par
 * {@code minLength}/{@code maxLength} : <b>aucune classe de caracteres</b>. Un saut de ligne
 * traverse donc le REST, la table {@code orders}, le topic, et arrive tel quel dans le journal,
 * ou il fabrique une ligne entiere — horodatage, niveau et prefixe compris.
 *
 * <p><b>Pourquoi cela compte particulierement ici.</b> La methode de travail de ce depot consiste
 * a LIRE les journaux comme preuve : {@code CLAUDE.md} §6.6 n'accepte une tache comme faite
 * qu'apres avoir colle la sortie de sa verification, et toute la phase 9 a ete validee en
 * comptant des lignes {@code [CA]}, {@code [STOCK]} et {@code [STOCK+CMD]}. Une ligne forgee ne
 * salit pas seulement la trace : elle fabrique l'evidence que le projet traite comme verite
 * terrain.
 *
 * <p><b>Pourquoi au point de journalisation, et non dans la donnee.</b> Deux raisons. D'abord la
 * valeur est juste : c'est son RENDU dans un format a lignes qui est ambigu, donc c'est au rendu
 * de s'en occuper. Nettoyer l'agregat lui-meme falsifierait une position de stock pour un
 * probleme d'affichage. Ensuite {@code LabProducerController} ecrit <b>directement</b> dans les
 * topics sans passer par {@code PlaceOrderRequest} : une validation d'entree, si stricte
 * soit-elle, ne couvre pas ce chemin — ni les evenements deja ecrits.
 *
 * <p><b>Le piege de l'assainisseur incomplet.</b> La premiere version employait
 * {@code \p{Cntrl}}, qui est ASCII seul en Java et laissait donc passer les controles Unicode
 * — voir {@link #CONTROL_CHARACTERS}. Un assainisseur incomplet est pire qu'absent : il fait
 * croire la question reglee, comme la constante {@code LISTENED_STAGES} de la phase 7.
 *
 * <p><b>Ce qui n'a PAS ete fait, et pourquoi.</b> Ajouter un {@code pattern} au JSON Schema
 * d'{@code OrderPlaced} serait le geste evident, et il serait dangereux ici :
 * {@code json.fail.invalid.schema} vaut {@code true} des deux cotes, donc un seul record
 * historique hors motif echouerait a la deserialisation et partirait en DLT « en se faisant
 * passer pour une panne » (CLAUDE.md §5). Et restreindre un champ est une evolution de contrat a
 * negocier, pas un correctif. La contrainte va donc a l'entree REST, ou elle refuse en 400 sans
 * rien casser du passe.
 */
public final class LogSafe {

    /**
     * Les categories Unicode de controle, format et separateur de ligne.
     *
     * <p><b>Et non {@code \p{Cntrl}}</b>, qui etait la premiere version de cette classe et que
     * la mesure a desavouee. En Java ce raccourci est <b>ASCII seul</b> —
     * {@code [\x00-\x1F\x7F]} — donc U+0085 (NEL), U+2028 (LINE SEPARATOR), U+2029
     * (PARAGRAPH SEPARATOR), U+009B (CSI) et U+202E (RIGHT-TO-LEFT OVERRIDE) passaient tous.
     *
     * <p>Ce n'est pas une subtilite theorique ici, et le detail qui le prouve merite d'etre
     * garde : {@code str.splitlines()} de Python <b>coupe</b> sur U+0085, U+2028 et U+2029
     * (mesure : {@code "A\u2028B".splitlines()} rend 2 lignes), et c'est avec
     * {@code splitlines()} que chaque journal de la phase 9 a ete analyse pour produire les
     * chiffres de {@code docs/TASKS.md}. Un differentiel d'analyseur ou l'analyseur dupe est
     * <b>l'outil de mesure du projet</b>.
     *
     * <p>Le detail des categories : {@code Cc} les controles C0 et C1, {@code Cf} les caracteres
     * de format — dont les surcharges bidirectionnelles, qui ne coupent aucune ligne mais font
     * <b>lire une ligne a l'envers</b> dans un terminal, donc afficher autre chose que ce qui
     * est ecrit —, {@code Zl} et {@code Zp} les separateurs de ligne et de paragraphe.
     *
     * <p>Volontairement des categories de controle, et <b>non</b> une liste blanche ASCII : les
     * messages de ce depot sont en francais, et une liste blanche mutilerait « reference »,
     * « deja », « preuve agee de ».
     */
    private static final String CONTROL_CHARACTERS = "[\\p{Cc}\\p{Cf}\\p{Zl}\\p{Zp}]";

    /**
     * Longueur maximale rendue.
     *
     * <p>Plus large que les 64 caracteres du schema, pour qu'une valeur conforme ne soit jamais
     * tronquee, et assez courte pour qu'une valeur venue du laboratoire ne noie pas la ligne.
     */
    static final int MAX_LENGTH = 80;

    private LogSafe() {
    }

    /**
     * Rend la valeur sur une seule ligne, sans caractere de controle.
     *
     * <p>Remplacement par {@code _} plutot que suppression : supprimer rendrait
     * {@code "SKU-1\nSKU-2"} indistinguable de {@code "SKU-1SKU-2"}, donc effacerait la trace de
     * la tentative. Le {@code _} dit qu'il y avait quelque chose la.
     */
    public static String oneLine(String value) {
        if (value == null) {
            return "null";
        }
        String flattened = value.replaceAll(CONTROL_CHARACTERS, "_");
        return flattened.length() <= MAX_LENGTH
                ? flattened
                : flattened.substring(0, MAX_LENGTH) + "…";
    }
}
