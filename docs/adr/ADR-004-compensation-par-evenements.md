# ADR-004 — Compenser par des événements, et non par des commandes

- **Statut** : accepté
- **Date** : 2026-12-19
- **Phase** : 6 (P6-T1)
- **Contexte** : saga « commande » sur 4 services, avant toute ligne de listener
- **Porte sur** : la branche de compensation (P6-T6), le timeout (P6-T7), et les clés de
  partition des événements de stock

---

## Décision

**1. Aucune commande ne circule sur les topics de la saga.** La compensation est déclenchée par
le fait `OrderCancelled`, que chaque participant écoute pour défaire ce qu'il a engagé :
`payment-service` publie `PaymentRefunded`, `inventory-service` publie `StockReleased`.

Le plan de `docs/TASKS.md` nommait `RefundPayment` en P6-T6. **Cet événement n'existera pas.**

**2. Les événements de stock restent clés sur `sku`**, conformément au tableau des topics
(CLAUDE.md §2), et `order-service` **compte** les réservations d'une commande au lieu d'en
attendre une seule.

**3. Toute compensation est idempotente et tolère « il n'y avait rien à défaire »** — ce n'est
pas une erreur, c'est le cas normal quand l'annulation précède l'engagement.

---

## Le problème

P6-T6 décrit la branche de compensation comme `StockUnavailable → RefundPayment →
OrderCancelled`. Écrite ainsi, elle pose trois questions auxquelles il faut répondre **avant**
d'écrire `payment-service`, parce que la réponse change la forme des topics et des contrats.

1. `RefundPayment` est un nom à l'**impératif**. Or CLAUDE.md §4 est explicite : les événements
   sont au passé, les commandes à l'impératif, et **un topic d'événements ne transporte pas de
   commandes**. Il faudrait donc soit renommer, soit créer un topic de commandes.
2. Qui l'émet ? Si c'est `order-service`, alors `order-service` *dit à* `payment-service` quoi
   faire. C'est de l'orchestration, dans un projet dont le premier choix non négociable est la
   **chorégraphie** (CLAUDE.md §1, ADR-001).
3. L'ordre de la chaîne suppose que l'autorisation existe déjà quand on la rembourse. Or avec un
   timeout (P6-T7), l'annulation peut être publiée **avant** que l'autorisation n'arrive.

---

## Les options

| Option | Mécanisme | Ce qu'elle coûte |
|---|---|---|
| **A. Topic de commandes** | `shop.payment.commands.v1`, `order-service` y publie `RefundPayment` | un topic de plus par participant, et un couplage : l'émetteur doit savoir *quoi* l'autre sait faire |
| **B. Commande sur le topic d'événements** | `RefundPayment` publié sur `shop.payment.events.v1` | viole CLAUDE.md §4 ; un consumer ne peut plus supposer que ce qu'il lit est un fait |
| **C. Compensation par le fait** | `OrderCancelled` publié, chaque participant en tire ses conséquences | le compensateur doit retrouver *son* engagement à partir de l'`orderId`, donc tenir un état |

---

## Pourquoi C

### 1. C'est la seule option qui garde la chorégraphie

Avec A ou B, `order-service` doit savoir que le paiement se rembourse, que le stock se libère, et
dans quel ordre. Il devient le seul endroit où la saga est connue en entier : un orchestrateur,
écrit sans le dire. Avec C, il publie « cette commande est annulée » et ne sait pas qui réagit —
exactement le découplage que la phase 0 a posé comme raison d'être du projet.

Le test qui le prouve est simple à énoncer : **ajouter un cinquième participant qui doit
compenser** (un service de fidélité qui rend des points). Avec C, on l'abonne à `OrderCancelled`
et aucun service existant ne change. Avec A, `order-service` doit apprendre à publier
`RevokeLoyaltyPoints`.

### 2. Le fait est vrai plus longtemps que la commande

`OrderCancelled` reste vrai pour toujours : la commande a été annulée. `RefundPayment` est une
intention, qui n'a de sens que si une autorisation existe — et qui devient fausse, ou absurde, si
elle arrive deux fois, ou avant l'autorisation, ou après un remboursement déjà fait.

C'est ce qui rend la compensation par événement **naturellement idempotente** : `payment-service`
ne se demande pas « dois-je exécuter cet ordre ? » mais « quel est mon état pour cette commande,
sachant qu'elle est annulée ? ». La seconde question a toujours une réponse, même au deuxième
passage, même quand rien n'a été autorisé.

### 3. Elle répond au problème de la réponse en retard

La séquence qui casse A et B :

```
t0   OrderPlaced
t1   (rien ne revient — payment-service est en retard)
t2   timeout  →  OrderCancelled
t3   PaymentAuthorized   ← arrive après l'annulation
```

Avec une commande, il n'y a personne pour l'émettre : `order-service` a déjà annulé et fermé le
dossier à t2. Avec C, `payment-service` **sait** à t2 que la commande est annulée ; quand il
traite ou produit l'autorisation à t3, il rembourse immédiatement — ou refuse d'autoriser. La
connaissance est du côté de celui qui agit, et c'est précisément ce que la chorégraphie
signifie.

### 4. Ce que C coûte, et pourquoi c'est acceptable

Chaque compensateur doit tenir un **état par commande** : « ai-je autorisé ? ai-je réservé ? ».
C'est du travail en plus, et c'est inévitable — il l'aurait de toute façon pour ne pas autoriser
deux fois le même paiement. La table `processed_event` de la phase 4 ne suffit pas : elle dit
« ai-je vu cet **événement** », pas « ai-je engagé cette **ressource** ». Les deux sont
nécessaires, et ne doivent pas être confondues.

---

## Les clés de partition du stock

Deuxième décision, moins visible mais structurante.

`shop.inventory.events.v1` est clé sur **`sku`** (CLAUDE.md §2). Une commande de trois articles
reçoit donc trois `StockReserved` sur jusqu'à trois partitions, sans ordre entre elles. L'autre
choix aurait été de clé sur `orderId` — une seule réponse, un seul ordre, un code de saga plus
simple.

**Refusé**, parce que la clé sert l'ordre du **domaine**, pas la commodité du consumer : deux
réservations concurrentes sur `SKU-1` doivent être ordonnées entre elles, sinon le stock se
calcule faux, et c'est la seule garantie d'ordre que Kafka offre. Changer la clé pour simplifier
la saga ferait payer au domaine du stock le confort d'`order-service`.

Conséquences assumées, toutes à traiter en P6-T3 et P6-T5 :

- `order-service` **compte** les `sku` distincts réservés et les compare au nombre de lignes de
  `OrderPlaced`. Compter des `sku` distincts, et non incrémenter : un rejeu depuis la DLT ou un
  rebalancing ferait sinon passer la commande à l'étape suivante avec deux réponses sur trois.
- `inventory-service` décide **par commande** (tout ou rien, dans une transaction Postgres) et
  publie **par article**. L'atomicité est dans la base, la granularité dans les événements.
- Il n'y a donc **jamais de réservation partielle** à libérer quand une ligne manque.
  `StockReleased` ne sert qu'à l'annulation d'une commande déjà réservée.

---

## Conséquences

### Sur les contrats

- `PaymentRefunded`, `StockReleased` et `OrderCancelled` (avec un champ `reason` :
  `PAYMENT_DECLINED`, `STOCK_UNAVAILABLE`, `TIMEOUT`) entrent dans `common-events`.
- `RefundPayment` n'y entre pas. Aucun topic `*.commands.*` n'est créé.
- `OrderCancelled` devient l'événement le plus écouté de la saga : trois services y réagissent.
  C'est un **point de couplage par le contrat** — son champ `reason` ne pourra pas changer de
  signification sans casser trois consumers.

### Sur l'exploitation

- Une compensation qui échoue part en DLT comme n'importe quel traitement : elle n'a pas de
  chemin privilégié. Une commande peut donc rester annulée **sans** être remboursée, et c'est
  visible dans `shop.payment.events.v1.dlt`, pas dans l'état de la commande. La phase 11 devra
  une métrique pour ça.
- Il n'existe aucun endroit où lire « où en est la saga » : l'information est répartie. C'est le
  prix de la chorégraphie, et la raison d'être de la propagation du `correlationId` (P6-T8) et de
  `docs/saga-commande.md`.

### Ce qui ferait rouvrir cette décision

Un besoin de **politique de compensation centralisée** — par exemple « ne jamais rembourser avant
accord d'un humain au-dessus de 500 € ». Une règle de ce genre ne tient pas dans un participant
qui réagit à un fait : elle demande un endroit qui décide, donc un orchestrateur, au moins pour
cette branche. Ce serait un changement de nature, pas un réglage, et il mériterait son propre
ADR.

---

## Références internes

- Carte de la saga : [docs/saga-commande.md](../saga-commande.md)
- Chorégraphie plutôt qu'orchestration, décidé en phase 0 :
  [ADR-001](ADR-001-choix-stack.md)
- Idempotence consumer, clé `(event_id, consumer_group)` :
  [docs/patterns/04-retry-dlq-idempotence.md](../patterns/04-retry-dlq-idempotence.md)
- Outbox, obligatoire pour chaque participant :
  [docs/patterns/05-outbox-transactionnel.md](../patterns/05-outbox-transactionnel.md)
