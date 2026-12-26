package com.formation.eda.order.domain;

import tools.jackson.databind.node.ObjectNode;

/**
 * Transforme le payload d'un evenement d'une version du contrat vers la suivante (P8-T8).
 *
 * <p><b>POURQUOI UPCASTER AU CHARGEMENT, ET NON MIGRER LA TABLE.</b> Le reflexe est d'ecrire un
 * {@code update order_events set payload = ...}. C'est precisement ce qu'un event store interdit :
 * un evenement est un <b>fait passe</b>, et reecrire un fait detruit la seule propriete pour
 * laquelle on paie cette table. Trois consequences concretes, au-dela du principe :
 * <ul>
 *   <li>le meme payload est deja parti sur un topic, ou il restera tel quel pendant toute la duree
 *       de retention — la base et le topic divergeraient ;
 *   <li>une migration doit s'executer <b>une seule fois</b>, et rien ne garantit qu'elle n'a pas
 *       deja tourne a moitie ; un upcaster, lui, est idempotent par construction, puisqu'il est
 *       choisi d'apres la version <b>portee par le payload</b> ;
 *   <li>une migration ratee est irreversible, alors qu'un upcaster faux se corrige en redeployant.
 * </ul>
 *
 * <p><b>Le payload est transforme en JSON, pas en objet.</b> Deserialiser un payload v1 vers la
 * classe v2 pour le corriger ensuite suppose que la classe v2 sache representer la forme v1 — ce
 * qui n'est vrai que pour un ajout de champ, et faux des le premier renommage ou retypage. Agir sur
 * l'arbre JSON est la seule forme qui tienne pour toutes les evolutions.
 *
 * <p><b>Les upcasters se CHAINENT.</b> Un payload v1 relu par du code v3 traverse v1&nbsp;&rarr;&nbsp;v2
 * puis v2&nbsp;&rarr;&nbsp;v3. Ecrire un saut direct v1&nbsp;&rarr;&nbsp;v3 double la logique a
 * chaque version et fait diverger les deux chemins ; le jour ou seul le saut direct est corrige,
 * l'histoire se relit differemment selon qu'elle vient de v1 ou de v2.
 */
public interface OrderEventUpcaster {

    /** Le type logique d'evenement concerne, par exemple {@code OrderPlaced.TYPE}. */
    String eventType();

    /** La version <b>depuis</b> laquelle cet upcaster transforme. Il produit {@code from() + 1}. */
    int from();

    /**
     * Transforme le payload en place et rend l'arbre modifie.
     *
     * <p>L'appelant a deja verifie le type et la version : cette methode n'a pas a se defendre
     * d'etre appelee a tort, et ne doit surtout pas devenir tolerante — un upcaster qui « ne fait
     * rien si le champ est deja la » masquerait un enchainement de versions casse.
     */
    ObjectNode upcast(ObjectNode payload);
}
