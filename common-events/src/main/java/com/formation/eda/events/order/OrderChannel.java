package com.formation.eda.events.order;

/**
 * Le canal par lequel une commande est arrivee. Ajoute par la <b>version 2</b> du contrat
 * {@code OrderPlaced} (P8-T8).
 *
 * <p><b>POURQUOI {@link #UNKNOWN} EST UNE VALEUR, ET NON {@code null}.</b> Les commandes ecrites
 * avant la v2 n'ont pas de canal — non pas « le canal web », mais <b>aucune information</b>. Les
 * faire remonter comme {@code WEB} fabriquerait une donnee que personne n'a observee, et le jour ou
 * quelqu'un comptera les commandes par canal, les anciennes gonfleront le web sans qu'aucune ligne
 * de code ne mente visiblement. {@code UNKNOWN} dit « on ne sait pas », ce qui est la verite, et un
 * rapport qui l'affiche pose la bonne question a celui qui le lit.
 *
 * <p><b>Et pourquoi une valeur plutot que {@code null}</b> : {@code null} se propage en silence
 * ({@code NullPointerException} trois couches plus loin, ou un {@code switch} qui tombe dans son
 * {@code default}), alors qu'une constante nommee se compte, se groupe et s'affiche comme les
 * autres. Le domaine refuse d'ailleurs {@code null} — c'est l'upcasting qui garantit qu'une
 * histoire v1 arrive avec {@code UNKNOWN}.
 */
public enum OrderChannel {

    /** Commande passee depuis le site web. */
    WEB,

    /** Commande passee depuis l'application mobile. */
    MOBILE,

    /** Commande saisie en magasin. */
    STORE,

    /**
     * Canal inconnu : commande anterieure a la v2 du contrat, ou client qui ne l'a pas renseigne.
     *
     * <p>Ce n'est pas une valeur par defaut commode, c'est un <b>constat</b>. Un consumer qui
     * agrege par canal doit la traiter comme une categorie a part entiere, jamais la replier sur
     * une autre.
     */
    UNKNOWN
}
