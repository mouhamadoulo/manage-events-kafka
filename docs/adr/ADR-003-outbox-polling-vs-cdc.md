# ADR-003 — Publier l'outbox par polling, et non par CDC (Debezium)

- **Statut** : accepté
- **Date** : 2026-12-19
- **Phase** : 5 (P5-T6)
- **Contexte mesuré** : `order-service`, Postgres 18, Spring Boot 4.2.0, spring-kafka 4.2.0,
  Kafka 4.4.0, `eda.outbox.poll-interval = 500ms`

---

## Décision

Le relais de l'outbox est un **polling applicatif** : un `@Scheduled` toutes les 500 ms, sur un
ordonnanceur à **un seul thread**, qui lit les lignes non publiées et les envoie une par une
dans leur propre transaction.

**Pas de Debezium, pas de connecteur Kafka Connect, pas de réplication logique** dans ce projet.
La décision est pédagogique autant que technique, et elle est **réversible** : la frontière est
la table `outbox`, pas le code.

---

## Le problème à trancher

L'outbox résout le dual-write (cf. [fiche 05](../patterns/05-outbox-transactionnel.md)), mais
elle déplace la question : **qui lit la table et publie ?** Trois réponses sérieuses.

| Option | Mécanisme | Latence | Ce qu'il faut exploiter |
|---|---|---|---|
| **A. Polling applicatif** | `select ... where published_at is null`, toutes les N ms | ≈ N/2 | rien de plus que le service |
| **B. CDC / Debezium** | lecture du **WAL** par réplication logique, via Kafka Connect | quelques ms | Connect (workers, connecteurs), un slot de réplication, la supervision des deux |
| **C. `LISTEN` / `NOTIFY`** | un trigger Postgres réveille le publisher | quelques ms | un trigger, et un fallback de polling quand même |

---

## Pourquoi A

### 1. La latence du polling est connue, bornée et suffisante ici

Mesurée sur cinq commandes, latence = `published_at - created_at` :

```
 id | latence_s
----+-----------
  6 |     0.230
  7 |     0.330
  8 |     0.110
  9 |     0.385
 10 |     0.155
```

Moyenne **242 ms** ≈ la moitié de l'intervalle. Un événement arrive en moyenne au milieu de la
fenêtre d'attente : c'est arithmétique, pas empirique. Pour une saga de commande e-commerce,
250 ms entre le `COMMIT` et le départ de l'événement ne change rien pour l'utilisateur — le
`202 Accepted` est déjà parti.

Et le réglage est une propriété, pas une réécriture : `eda.outbox.poll-interval = 100ms` divise
la latence par cinq. Le plancher, lui, est le polling lui-même.

### 2. Le coût d'un tour à vide est négligeable, et il le reste

```
explain (analyze, buffers) select ... from outbox o where published_at is null ...

Limit  (actual time=0.019..0.021 rows=0.00 loops=1)
  Buffers: shared hit=1
  ->  Index Scan using outbox_pending_idx on outbox o   (rows=0.00)
Execution Time: 0.088 ms
```

**Une seule page lue, 0,088 ms**, file vide. L'index `outbox_pending_idx` est **partiel**
(`where published_at is null and quarantined_at is null`) : il ne contient que la file
d'attente, pas l'historique. Le coût du polling ne grandit donc **pas** avec la table — c'est
cette propriété, et non la fréquence, qui rend l'option A tenable. Deux requêtes par seconde à
0,09 ms, c'est 0,02 % d'un cœur.

L'anti-jointure sur les agrégats en quarantaine n'est *jamais exécutée* quand la file est vide
(`never executed` dans le plan) : elle ne coûte que lorsqu'il y a du travail.

### 3. Debezium publierait le mauvais objet

Un connecteur CDC publie **des changements de lignes**, pas des événements métier. Sur la table
`outbox`, chaque message serait une enveloppe Debezium (`before`, `after`, `source`, `op`)
contenant la ligne. Pour obtenir `OrderPlaced` au format du contrat, il faut la *Outbox Event
Router* SMT : une transformation côté Connect, configurée en JSON, qui décide du topic, de la
clé et du payload.

Autrement dit, les décisions que cette phase a prises **en Java et sous test** — le topic choisi
par l'écrivain, la clé de partition figée à l'écriture, la sérialisation Confluent, le
`json.fail.invalid.schema` — migreraient dans la configuration d'un connecteur, hors du dépôt,
hors des tests, et hors de ce qu'un lecteur de ce projet peut inspecter.

### 4. Et surtout, CDC ne sait pas attendre la séquence manquante

C'est l'argument qui tranche, et il n'est pas d'ordre pratique.

La garantie de cette phase est qu'une ligne n'est publiée **que si sa séquence est exactement la
suivante attendue** pour son agrégat. Debezium lit le WAL : il publie dans l'ordre des **commits**,
ce qui est un ordre correct — mais il n'a aucun moyen de **retenir** la séquence 3 en attendant
que la 2 arrive, ni de mettre un agrégat de côté après un échec. Il ne connaît ni
`outbox_progress`, ni la quarantaine, ni la notion d'agrégat.

Sur le flux nominal, l'ordre des commits suffit. Il cesse de suffire dès qu'une ligne échoue à
la publication : avec CDC, la suivante du même agrégat part quand même.

> La vraie comparaison n'est donc pas « polling lent contre CDC rapide », mais **« un publisher qui
> peut arrêter un agrégat contre un flux qui ne le peut pas »**.

### 5. Ce qu'un slot de réplication coûte quand personne ne regarde

Un slot de réplication logique **retient le WAL** tant que son consommateur n'a pas avancé. Un
Connect arrêté un week-end, et Postgres garde les segments : le disque se remplit jusqu'à ce que
la base refuse d'écrire. C'est une panne d'exploitation qui n'existe pas du tout avec un
`select` toutes les 500 ms — là, un publisher arrêté laisse simplement des lignes en attente, et
`eda.outbox.oldest.unpublished.age.seconds` le dit.

Pour un projet dont le but est d'**apprendre les mécanismes**, ajouter deux systèmes à exploiter
(Connect + réplication logique) pour gagner 240 ms serait un mauvais échange.

---

## Pourquoi pas C (`LISTEN` / `NOTIFY`)

Séduisant : latence de quelques millisecondes, aucun composant de plus.

Mais `NOTIFY` est **émis au commit et livré une seule fois** à qui écoute *à ce moment-là*. Un
publisher redémarré, une connexion coupée, un `NOTIFY` perdu — et l'événement n'est jamais
réveillé. Il faut donc **garder le polling** comme filet, et l'on se retrouve avec deux chemins
de réveil, dont un rare : exactement le genre de code dont les bugs n'apparaissent qu'en
production. Le gain réel ne porterait que sur la latence, déjà jugée suffisante au point 1.

Retenu comme **évolution possible** : `NOTIFY` en accélérateur *au-dessus* du polling, jamais à
sa place.

---

## Conséquences

### Acceptées

- **Latence de publication ≈ 250 ms** en configuration par défaut, et au moins quelques
  millisecondes dans tous les cas. Une commande n'est pas « instantanée » dans la saga.
- **Une seule instance publie à la fois** (`pg_try_advisory_xact_lock`). Le débit de publication
  ne monte pas avec le nombre d'instances d'`order-service`. C'est le prix de l'ordre par
  agrégat, et c'est assumé tant que le débit n'est pas le sujet.
- **Le publisher est du code à nous**, donc à tester et à maintenir : contiguïté, quarantaine,
  purge, métriques. Debezium aurait apporté une partie de cela déjà écrite — mais pas la
  contiguïté (point 4).
- **Un `@Scheduled` qui ne tourne pas est une panne muette.** Constatée le 2026-12-19 :
  `@EnableScheduling` manquait sur `order-service`, et l'outbox a accumulé sans un mot pendant
  quatre tâches. Le CDC n'a pas ce mode de défaillance — un connecteur arrêté se voit dans
  Connect. Garde-fou ajouté :
  `OrderServiceApplicationTest.theOutboxPollingAndPurgeAreActuallyScheduled`.

### Obligations qui en découlent

- `eda.outbox.oldest.unpublished.age.seconds` est la métrique de santé du relais, pas un
  indicateur de confort : c'est elle, et elle seule, qui distingue « ça va » de « personne ne
  publie ». À surveiller dès la phase 11.
- L'index partiel `outbox_pending_idx` est une **condition de validité** de cette décision, pas
  une optimisation. Le supprimer rendrait chaque tour proportionnel à la taille de la table.
- La purge (P5-T5) partage le thread du polling : elle est bornée à 1 000 lignes par passage pour
  qu'une purge longue ne retarde pas une publication.

### Ce qui rend la décision réversible

La frontière est la **table**, pas le code. Passer à Debezium demanderait :

1. un connecteur Postgres + la SMT *Outbox Event Router*, avec le mapping topic / clé / payload ;
2. le retrait du `@Scheduled` et du producteur dédié ;
3. **une autre réponse au point 4** — la contiguïté par agrégat devrait être garantie
   autrement (par exemple en n'écrivant dans l'outbox qu'après la ligne précédente, ce qui
   déplacerait le problème dans la transaction métier).

Les points 1 et 2 sont du travail ; le point 3 est un vrai choix d'architecture. C'est lui qu'il
faudra rouvrir, pas la plomberie.

---

## Références internes

- Fiche du pattern : [docs/patterns/05-outbox-transactionnel.md](../patterns/05-outbox-transactionnel.md)
- Schéma : `common-kafka/src/main/resources/db/migration/shared/V2__outbox.sql`
- Idempotence consumer, qui absorbe les doublons que l'outbox ne prévient pas :
  [docs/patterns/04-retry-dlq-idempotence.md](../patterns/04-retry-dlq-idempotence.md)
