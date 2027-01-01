# ADR-008 — Rebalancing : le defaut ressemble au reglage qu'on cherche

- **Statut** : accepte
- **Date** : 2026-12-31
- **Phase** : 12 (production readiness), tache P12-T3
- **Remplace / complete** : [ADR-006](ADR-006-dimensionnement-partitions.md) (dimensionnement des partitions)

---

## Contexte

P12-T1 a mesure que `spring.kafka.listener.concurrency` n'etait declaree nulle part, donc que
chaque conteneur tournait a **un** thread : le parallelisme effectif d'un service etait son nombre
de `@KafkaListener`, jamais son nombre de partitions. La tache a legue la question a P12-T3, avec
celle de la strategie d'assignation et du budget de traitement d'un lot.

Les trois reglages ont le meme defaut de forme, et c'est ce qui unit cette decision : **le defaut
de Kafka, ou de Boot, ressemble exactement au reglage qu'on voulait poser.**

---

## Les faits, mesures a l'appui

Valeurs effectives lues en construisant un `ConsumerConfig` minimal (kafka-clients 4.4.0) :

```
group.protocol                = classic
partition.assignment.strategy = [RangeAssignor, CooperativeStickyAssignor]
max.poll.interval.ms          = 300000
max.poll.records              = 500
session.timeout.ms            = 45000
heartbeat.interval.ms         = 3000
```

### 1. Le defaut CONTIENT le cooperatif et elit l'eager

La liste par defaut porte `CooperativeStickyAssignor`, et le groupe choisit le **premier** commun a
tous ses membres : donc `RangeAssignor`, donc un rebalancing **eager**. Verifie au broker avant
tout reglage : `ASSIGNMENT-STRATEGY = range`.

Une valeur explicite qui recopie la liste par defaut ne change donc **rien** — c'est le defaut que
le garde-fou de cette tache interdit nommement.

### 2. Le cooperatif est plus LONG, et ce n'est pas ce qu'il optimise

Mesure du 2026-12-31 sur `notification-service`, 9 partitions (3 topics x 3), deux instances, la
seconde demarree pendant que la premiere tient tout le groupe. Le « trou » est l'intervalle
pendant lequel **personne** ne possede une partition, reconstruit par partition depuis les deux
journaux.

| Strategie | Duree totale | Revoquees | Revoquees pour rien | Trou / partition | Cout cumule (partition x ms) |
|---|---|---|---|---|---|
| `range` (defaut) | **317 ms** | 9 sur 9 | **5** | 295 – 317 ms | **2 734** |
| `cooperative-sticky`, `heartbeat` 3000 | **3 063 ms** | 3 sur 9 | 0 | 3 047 – 3 063 ms | **9 169** |
| `cooperative-sticky`, `heartbeat` 500 | **559 ms** | 3 sur 9 | 0 | 556 – 559 ms | **1 672** |

Trois lectures, dont deux contre-intuitives.

- Le cooperatif est **9,7 fois plus long** que l'eager : il fait deux tours. « Cooperative-sticky,
  c'est plus rapide » est faux.
- Ce qu'il optimise est la **surface d'arret**, pas la duree : les 6 partitions qui ne changent pas
  de proprietaire ne cessent jamais de consommer, la ou l'eager arrete les 9. Et l'eager en revoque
  **5 pour rien** — abandonnees puis rendues a leur proprietaire.
- Le second tour attend un battement de coeur. **Laisse au defaut, le cooperatif coute 3,4 fois
  plus cher que l'eager qu'il remplace** ; a 500 ms, 1,6 fois moins. C'est un reglage a **deux
  cles**, et poser la premiere seule fait l'inverse de ce qu'on cherche.

### 3. Face a une panne, la strategie ne compte pour rien

Meme banc, instance tuee de force pendant une rafale :

```
17:06:42.517  instance 2 tuee
17:07:29.483  ses 3 partitions reassignees
              -> 46,97 s sans aucun consumer
```

C'est `session.timeout.ms` (45 s), faute de `LeaveGroup` — et c'est **independant de la
strategie**. Les 317 ms de l'eager et les 3 063 ms du cooperatif sont donc du bruit a cote : le
choix de strategie ne joue que sur les arrets **propres** (deploiement roulant, mise a l'echelle),
jamais sur une panne.

### 4. `max.poll.interval.ms` est un budget d'ATTENTE, pas de debit

Le budget couvre le traitement d'un **lot entier**, donc il se lit avec `max.poll.records` :

| Rythme mesure | Lot de 500 | Contre 300 s |
|---|---|---|
| 6,23 ms/record (P12-T1, un thread) | 3,1 s | marge x96 |
| 15,03 ms/record (pire cas P12-T1) | 7,5 s | marge x40 |
| 1,61 ms/record (ce jour, trois threads) | 0,8 s | marge x370 |

Le debit ne menace donc **jamais** ce budget. Ce qui le menace est l'**attente**, et ce depot en a
une non bornee : `on conflict do nothing` **attend** la fin d'une insertion concurrente non
commitee (mesure P7-T6 : plus de 420 s de blocage, sans un mot). UN seul record suffit alors a
depasser le budget, et le prix est le re-traitement du lot entier par un autre membre.

### 5. L'instrument de mesure mentait

`POST /lab/producer/burst` appelait `template.send(topic, cle, evenement)` : **aucun header de
contrat**, pendant que `/one`, dans le meme fichier, les posait tous — et portait le commentaire
qui dit pourquoi. Consequence mesuree sur 5 000 records : 5 000 lignes
« pas de header eventId : traitement SANS deduplication », et **0,13 ms** par record au lieu de
6,23 ms, faute d'aller-retour vers `processed_event`.

Un facteur **46** sur exactement la grandeur que `max.poll.interval.ms` doit couvrir. Toute mesure
de dimensionnement faite par la rafale etait donc fausse, dans le sens rassurant.

### 6. Kafka Streams ne se regle par aucune de ces cles

`StreamsConfig` **ecrase** `partition.assignment.strategy` par son `StreamsPartitionAssignor`
(verifie au bytecode de kafka-streams 4.4.0 : `map.put("partition.assignment.strategy",
StreamsPartitionAssignor.class.getName())`), et le moteur ne lit pas `spring.kafka.listener.*`. Le
parallelisme d'`analytics-service` vient donc de `num.stream.threads`, et poser l'assignor dans sa
configuration serait un reglage **inerte**.

### 7. Changer de strategie n'est reversible que dans un sens

| Mouvement | Intersection des protocoles | Resultat mesure |
|---|---|---|
| `[Range, Cooperative]` (defaut) rejoint un groupe `[Cooperative]` | `{Cooperative}` | **fonctionne** — groupe passe a 18 membres, strategie inchangee |
| `[Range]` seul rejoint un groupe `[Cooperative]` | **vide** | `InconsistentGroupProtocolException` **en boucle** |

Le second cas ne leve pas et n'abandonne pas : il reessaie. **3,9 Go de journal en deux minutes**,
3 345 occurrences dans les trois premiers mega-octets. Et l'instance en place ne sent **rien** —
groupe `Stable`, 9 membres, strategie intacte : le symptome est entierement du cote de l'arrivant,
qui repond pourtant `UP` en HTTP.

C'est la liste par defaut qui rendait la migration possible, et c'est precisement ce qu'on retire.

---

## Decision

1. **`spring.kafka.listener.concurrency: 3`** dans les cinq services de la saga — le nombre de
   partitions des topics metier, donc le maximum utile. **Et `applyConcurrency()` sur chaque
   fabrique construite a la main**, sans quoi la cle est inerte : Boot ne l'applique qu'a la
   sienne. L'absence de la cle **leve au demarrage** plutot que de retomber sur 1.

2. **`partition.assignment.strategy: CooperativeStickyAssignor`, seul.** Laisser `RangeAssignor`
   dans la liste reproduirait le defaut.

3. **`heartbeat.interval.ms: 500`**, parce que le point 2 sans celui-ci degrade le rebalancing.

4. **`max.poll.interval.ms` et `max.poll.records` explicites, egaux aux defauts**, avec le calcul
   du budget en commentaire. On ne les change pas : le probleme n'est pas leur valeur, c'est qu'on
   ne sait pas qu'elles forment un couple.

5. **`num.stream.threads: 3`** pour `analytics-service`, et **aucun** assignor : Streams l'ecrase.

6. **`/lab/producer/burst` pose les headers de contrat**, par la meme methode que `/one`.

7. **Aucun `group.instance.id`** (appartenance statique), bien qu'elle supprimerait les 47 s du
   point 3. Elle exige une identite stable par instance, donc un `StatefulSet` ou equivalent : le
   compose de ce depot n'en a pas, et une identite tiree au demarrage detruirait la propriete
   meme qu'on vient chercher. A reconsiderer avec P12-T6.

---

## Consequences

- Le parallelisme passe de 3 a **9 consumers** par service de la saga (3 `@KafkaListener` x 3), et
  d'une a **une partition par thread**. Mesure : 5 000 records repartis en 1 666 / 1 731 / 1 603
  entre les trois threads, **622 records/s** contre ~160 a un thread.
- Un rebalancing propre coute **1 672** partition x ms au lieu de 2 734, et ne revoque plus aucune
  partition pour rien.
- Un **retour en arriere** sur la strategie n'est plus possible sans vider le groupe d'abord. Toute
  instance redeployee avec l'ancienne configuration remplit le disque. C'est le prix du point 2, il
  est assume, et il est dans le garde-fou.
- Les mesures de charge du depot changent de valeur : la rafale passe de 0,13 a 1,61 ms par record,
  parce qu'elle mesure enfin le vrai chemin. Tout chiffre de debit anterieur a cette tache et tire
  de `/burst` est a lire comme « sans deduplication ».
- Trois fois le meme decoupage de Boot a present : metriques de producteur (P11-T1), extraction du
  contexte de trace (P11-T4), parallelisme (ici). Le garde-fou est a chaque fois le meme — derive
  des **fichiers**, parce qu'une fabrique construite a la main ne se signale pas.

---

## Alternatives ecartees

- **Garder `range`.** Defendable sur un consumer sans etat, ou l'eager coute moins cher en cumul
  (2 734 contre 9 169 avant reglage du heartbeat). Ecartee parce que les listeners de ce depot ont
  du travail en vol : un offset non commite au moment de la revocation est rejoue, et la saga a des
  effets en base.
- **`StickyAssignor`** (sticky mais eager) : garde le placement, garde le stop-the-world. Le
  placement n'est pas ce qui coute ici.
- **Baisser `max.poll.records` pour reduire le budget d'un lot.** Reduirait le debit sans soigner la
  cause : le chemin qui depasse le budget est une attente de verrou, qu'un lot plus petit ne borne
  pas.
- **`group.protocol: consumer` (KIP-848).** Le broker le supporte, le client est en `classic` par
  defaut. L'assignation passerait cote broker et `partition.assignment.strategy`,
  `session.timeout.ms` et `heartbeat.interval.ms` deviendraient **non supportes** — donc tout le
  raisonnement ci-dessus, et les mesures qui le portent, seraient a refaire contre des reglages
  **broker**. A traiter comme une tache a part, pas comme un effet de bord de celle-ci.
