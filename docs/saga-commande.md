# Carte de la saga « commande » (P6-T1)

> Phase 6. Référence vivante de la saga : états, événements, transitions, compensations.
> **Ce document est le contrat** que P6-T2 à P6-T8 implémentent ; la fiche pédagogique qui en
> tire les leçons est [docs/patterns/06-saga-choregraphiee.md](patterns/06-saga-choregraphiee.md).
> Décisions structurantes : [ADR-004](adr/ADR-004-compensation-par-evenements.md).

**État d'implémentation au 2026-12-21, phase 6 terminée (P6-T9)** : **les trois chemins de §5 sont
implémentés** — nominal (`OrderPlaced` → `OrderCompleted`), §5.1 (paiement refusé, rien à
compenser), §5.2 (stock indisponible, remboursement) et §5.3 (**expiration**). Avec elle sont
arrivées les deux choses qui n'avaient de sens que là : `StockReleased` (§5.2 l'exclut, la
réservation étant tout ou rien) et la **mémoire d'annulation** de §6.4, qui fait refuser une
réponse arrivant après l'annulation — logée dans `payment` et `reservation` plutôt que dans une
table à part, pour que la clé primaire arbitre au lieu d'une vérification préalable.
Le balayage des expirées est le **seul changement d'état du projet qu'aucun événement ne
déclenche** : une chorégraphie n'a personne pour constater qu'il ne s'est rien passé, donc chaque
agrégat surveille son propre abandon.
Depuis P6-T8, les quatre champs de l'enveloppe voyagent **aussi en headers Kafka** : une saga se
trace de bout en bout dans Kafka UI sans désérialiser un seul message. Le `causationId` est
**absent** — jamais vide — quand rien n'a causé l'événement, ce qui n'arrive que pour une racine
et pour une expiration.
La phase est close par P6-T9 : la fiche `06-saga-choregraphiee.md`, et la mise en commun des deux
choses que les cinq services se redisaient sans les vérifier — le corps d'un étage de retry et le
**câblage** des étages, qui se lit désormais dans le registre des conteneurs au lieu d'une
constante par service. **Trou connu** : `shipping-service` ignore `OrderCancelled` — §5.3 ne
lui demande rien, puisqu'une expiration en `PENDING_SHIPMENT` signifie que le `ShipmentCreated`
n'est jamais arrivé ; un colis créé dont l'événement traînerait dans un étage de retry ne serait
donc pas annulé.
Ce document a été écrit **avant** le code, et n'a pas été réécrit depuis : ce que P6-T2 à P6-T4 ont
dû en écarter est noté dans [TASKS.md](TASKS.md), tâche par tâche.

---

## 1. Ce qu'une saga chorégraphiée est, ici

Une commande traverse 4 services. Il n'y a **aucun coordinateur** : chaque service écoute des
faits, décide seul, et publie ses propres faits. Personne ne connaît la saga en entier — sauf ce
document.

La conséquence qui gouverne tout le reste : **il n'y a pas de rollback**. Une étape déjà validée
ne s'annule pas, elle se **compense** par une action inverse qui est elle-même un fait publié.
« Paiement autorisé » ne devient jamais « paiement jamais autorisé » : il devient « paiement
autorisé, puis remboursé ».

---

## 2. Les états de l'agrégat `Order`

Un seul service porte l'état de la commande : `order-service`. Les autres portent le leur
(paiement, stock, expédition) et ne connaissent pas celui de la commande.

| État | Signification | Terminal |
|---|---|---|
| `PENDING_PAYMENT` | `OrderPlaced` écrit, on attend le verdict du paiement | non |
| `PENDING_STOCK` | paiement autorisé, on attend les réservations de stock | non |
| `PENDING_SHIPMENT` | stock réservé pour **toutes** les lignes, on attend l'expédition | non |
| `COMPLETED` | expédition créée, la saga a abouti | **oui** |
| `CANCELLED` | la saga a échoué ou expiré ; les compensations éventuelles sont en cours ou faites | **oui** |

`PENDING_PAYMENT` est le seul état qui existe déjà en base (`PlaceOrderService`). Les quatre
autres arrivent avec P6-T5.

**Il n'y a pas d'état `REFUNDING`.** Le remboursement est un fait du domaine *paiement*, pas un
état de la commande : une commande annulée reste annulée, remboursée ou non. Suivre le
remboursement dans l'état de la commande dupliquerait une information dont `payment-service` est
déjà propriétaire — et deux représentations du même fait divergent toujours (même raisonnement
que « pas de colonne `status` à côté de `published_at` » dans l'outbox).

```
                      OrderPlaced
                           │
                           v
                  ┌─────────────────┐
         timeout  │ PENDING_PAYMENT │  PaymentDeclined
      ┌───────────┤                 ├──────────────┐
      │           └────────┬────────┘              │
      │                    │ PaymentAuthorized     │
      │                    v                       │
      │           ┌─────────────────┐              │
      │           │  PENDING_STOCK  │              │
      │           └────────┬────────┘              │
      │                    │                       │
      │     StockReserved  │  StockUnavailable     │
      │     × nb de lignes │  (1 suffit)           │
      │                    v                       │
      │           ┌─────────────────┐              │
      │           │ PENDING_SHIPMENT│              │
      │           └────────┬────────┘              │
      │                    │ ShipmentCreated       │
      │                    v                       │
      │             ┌─────────────┐                │
      │             │  COMPLETED  │                │
      │             └─────────────┘                │
      │                                            │
      └──────────────────> CANCELLED <─────────────┘
                     (+ compensations : §5)
```

---

## 3. Les événements

Tous portent l'enveloppe complète (`EventEnvelope`), et tous sont construits par
`EventEnvelope.causedBy(...)` **sauf** `OrderPlaced`, qui est racine (`root(...)`).

| Événement | Topic | Clé | Produit par | Consommé par |
|---|---|---|---|---|
| `OrderPlaced` ✅ | `shop.order.events.v1` | `orderId` | order | payment, notification |
| `PaymentAuthorized` | `shop.payment.events.v1` | `orderId` | payment | order, inventory, notification |
| `PaymentDeclined` | `shop.payment.events.v1` | `orderId` | payment | order, notification |
| `PaymentRefunded` | `shop.payment.events.v1` | `orderId` | payment | order, notification |
| `StockReserved` | `shop.inventory.events.v1` | **`sku`** | inventory | order, shipping |
| `StockUnavailable` | `shop.inventory.events.v1` | **`sku`** | inventory | order, notification |
| `StockReleased` | `shop.inventory.events.v1` | **`sku`** | inventory | order |
| `ShipmentCreated` | `shop.shipping.events.v1` | `orderId` | shipping | order, notification |
| `OrderCompleted` | `shop.order.events.v1` | `orderId` | order | notification |
| `OrderCancelled` | `shop.order.events.v1` | `orderId` | order | payment, inventory, notification |

✅ = existe déjà.

**Aucune commande sur ces topics.** `RefundPayment`, que le plan de P6-T6 nommait, n'existe pas :
voir [ADR-004](adr/ADR-004-compensation-par-evenements.md) et l'écart acté en §8. Les noms sont
tous au passé, parce que ce sont tous des faits (CLAUDE.md §4).

### Pourquoi les événements de stock sont clés sur `sku` et pas sur `orderId`

Parce que l'ordre qui compte dans le domaine du stock est celui des **mouvements d'un article**,
pas celui des commandes : deux réservations concurrentes sur `SKU-1` doivent être ordonnées entre
elles, sinon le stock se calcule faux. C'est la convention du tableau des topics (CLAUDE.md §2),
et elle a un prix, payé en §6.

---

## 4. Le chemin nominal, service par service

```
client ──POST /orders──> order-service
                           │  (phase 5 : état + outbox dans UNE transaction)
                           └─> shop.order.events.v1   OrderPlaced  [key=orderId]
                                   │
       payment-service ────────────┘
         autorise (règle de labo : refus si totalAmount > seuil)
         └─> shop.payment.events.v1  PaymentAuthorized  [key=orderId]
                 │                              │
   order-service ┘ PENDING_STOCK                └──> inventory-service
                                                       réserve TOUTES les lignes
                                                       en UNE transaction (§6)
                                                       └─> shop.inventory.events.v1
                                                             StockReserved × n  [key=sku]
                                   ┌─────────────────────────────┘
       order-service ──────────────┤ compte n réservations → PENDING_SHIPMENT
                                   └──> shipping-service
                                          crée l'expédition
                                          └─> shop.shipping.events.v1
                                                ShipmentCreated  [key=orderId]
                                                    │
       order-service ────────────────────────────────┘
         COMPLETED, puis shop.order.events.v1  OrderCompleted  [key=orderId]
                                                    │
       notification-service ────────────────────────┘  (terminal, read-side)
```

Chaque flèche sortante d'un service qui a une base passe par **son** outbox : c'est la règle
non négociable de CLAUDE.md §1. `payment-service`, `inventory-service` et `shipping-service`
auront donc chacun la table `outbox` partagée de `common-kafka` (migration `V2__outbox.sql`,
déjà dans le jar) et son publisher — avec `@EnableScheduling`, faute de quoi rien ne part et
rien ne le dit (piège de P5-T6).

---

## 5. Les compensations

Trois chemins d'échec, trois compensations. Toutes sont déclenchées par un **fait**, jamais par
une commande.

### 5.1 Paiement refusé — rien à compenser

```
PaymentDeclined ──> order-service : CANCELLED
                 └─> OrderCancelled (reason = PAYMENT_DECLINED)
```

Aucune ressource n'a été engagée : le stock n'a pas été touché. C'est le cas le plus simple, et
c'est pourquoi l'ordre des étapes compte — **payer avant de réserver** rend ce chemin gratuit,
réserver avant de payer obligerait à libérer du stock à chaque refus.

### 5.2 Stock indisponible — rembourser

```
StockUnavailable ──> order-service : CANCELLED
                  └─> OrderCancelled (reason = STOCK_UNAVAILABLE)
                          │
       payment-service ───┘  rembourse l'autorisation
                          └─> PaymentRefunded
                                  │
       order-service ─────────────┘  journalise, l'état reste CANCELLED
```

Le paiement a été autorisé : il **doit** être compensé. C'est la compensation au sens strict —
une action inverse, visible, qui laisse une trace. Et pas de `StockReleased` ici : la
réservation est **tout ou rien** (§6), donc quand une ligne manque, aucune n'a été posée.

### 5.3 Expiration — annuler, libérer, rembourser

```
PENDING_PAYMENT depuis > N minutes
   └─> order-service : CANCELLED
       └─> OrderCancelled (reason = TIMEOUT)
               ├─> payment-service  : PaymentRefunded si une autorisation existe
               └─> inventory-service: StockReleased × n si une réservation existe
```

C'est le chemin le plus délicat, et la raison est en §6 : **une réponse en retard peut arriver
après l'annulation**. `payment-service` et `inventory-service` doivent donc savoir répondre
« il n'y avait rien à compenser » sans échouer — une compensation est idempotente par
construction, ou elle ne vaut rien.

---

## 6. Les pièges d'ordre partiel

C'est la partie de ce document qui coûtera le plus cher si elle est ignorée.

### 6.1 Kafka n'ordonne qu'à l'intérieur d'une partition

`order-service` consomme **quatre** topics (paiement, stock, expédition, et ses propres
événements pour l'event store de la phase 8). Il n'existe **aucune** garantie d'ordre entre eux.
Un `StockReserved` peut arriver avant le `PaymentAuthorized` qui l'a causé : le second a été
publié sur un autre topic, par un autre service, avec son propre outbox et son propre délai.

> La seule chose qui soit garantie est l'ordre **par clé, par topic**. Tout le reste est une
> hypothèse.

Conséquence de conception : l'agrégat `Order` est une **machine à états tolérante au désordre**,
pas une séquence. Une transition inattendue (un `ShipmentCreated` alors qu'on est en
`PENDING_PAYMENT`) ne doit ni lever une exception métier, ni être appliquée : elle est
**journalisée et ignorée**, ou mise en attente. Et comme la marque d'idempotence est posée avant
le traitement (phase 4), tout chemin de sortie du listener doit **lever** — donc « ignorer » veut
dire lever une exception non-retryable qui part en DLT, pas sortir normalement.

### 6.2 Une commande à n lignes reçoit n réponses de stock, sur n partitions

`shop.inventory.events.v1` est clé sur `sku`. Une commande de 3 articles produit donc 3
`StockReserved` sur **jusqu'à 3 partitions différentes**, dans un ordre quelconque.

`order-service` doit **compter** : il connaît le nombre de lignes attendu, il l'a dans
`OrderPlaced`. Le comptage doit être **idempotent** — compter les `sku` distincts déjà réservés,
jamais incrémenter un compteur, sinon un rejeu depuis la DLT ou un rebalancing fait passer une
commande à `PENDING_SHIPMENT` avec deux réponses sur trois.

### 6.3 La réservation est tout ou rien, mais les faits sont par article

`inventory-service` décide **par commande** : il réserve toutes les lignes dans une seule
transaction Postgres, ou aucune. Il publie ensuite des faits **par article**, parce que c'est le
domaine du stock qui parle. Les deux ne se contredisent pas : l'atomicité est dans la base, la
granularité est dans les événements.

Si une seule ligne manque, il publie **un** `StockUnavailable` (clé = le `sku` fautif) et rien
d'autre. Il n'y a donc jamais de réservation partielle à libérer dans ce chemin.

### 6.4 Une réponse en retard après un état terminal

La commande est `CANCELLED` par expiration, puis le `PaymentAuthorized` arrive — il était en
route. Trois réactions possibles, une seule est juste :

| Réaction | Verdict |
|---|---|
| ignorer | **faux** : le client a été débité et personne ne le sait |
| rouvrir la commande | **faux** : un état terminal qui se rouvre n'est plus terminal, et le client a reçu son annulation |
| compenser | **juste** : la commande reste annulée, et `OrderCancelled` déclenche le remboursement |

C'est pour cela que le remboursement est déclenché par `OrderCancelled` et non par
`PaymentDeclined` ou par un timer : l'annulation est le fait, et elle peut être publiée **avant**
que l'autorisation n'existe. `payment-service` traite donc `OrderCancelled` en deux temps : s'il
a une autorisation, il rembourse ; sinon, il **mémorise** que cette commande est annulée, pour
refuser — ou rembourser immédiatement — l'autorisation qui arriverait après.

### 6.5 Le même événement, cinq groupes de consumers

`PaymentAuthorized` est lu par `order-service`, `inventory-service` et `notification-service`,
chacun dans **son** groupe. C'est exactement la raison pour laquelle la clé d'idempotence est
`(event_id, consumer_group)` et non `event_id` seul (CLAUDE.md §4) : sans le groupe, le premier
service à traiter l'événement le marquerait pour tous les autres.

---

## 7. Ce que chaque tâche de la phase doit livrer

| Tâche | Livrable, en une phrase |
|---|---|
| **P6-T2** | `payment-service` : base + outbox + listener `OrderPlaced` → `PaymentAuthorized` / `PaymentDeclined` (§5.1). **Fait le 2026-12-19.** Le listener `OrderCancelled` → `PaymentRefunded` est reporté en P6-T6 : voir la note ci-dessous |
| **P6-T3** | `inventory-service` : stock en base, réservation **tout ou rien** par commande, faits par `sku` (§6.3). **Fait le 2026-12-19.** A exigé un désérialiseur qui aiguille sur `eventType` et une projection locale des lignes de commande : [ADR-005](adr/ADR-005-projection-locale-et-attente-causale.md) |
| **P6-T4** | `shipping-service` : `StockReserved` complets → `ShipmentCreated`. **Fait le 2026-12-19.** Premier traitement né d'un **comptage** et non d'un fait unique : le comptage idempotent de §6.2 est donc arrivé ici, pas en P6-T5 — `shipping-service` est le service qui a besoin de savoir si le dernier article est arrivé |
| **P6-T5** | la machine à états de l'agrégat `Order`, tolérante au désordre, avec le **comptage idempotent** des réservations (§6.2). **Fait le 2026-12-19.** Trois classements seulement : état visé atteint (appliquer), devant (lever, donc attendre dans un étage de retry), derrière (relivraison, ne rien faire). Les transitions passent par un `select ... for update` : trois threads de conteneur peuvent traiter trois événements de la même commande |
| **P6-T6** | la branche de compensation complète, `StockReleased` compris (§5.2, §5.3) | **Fait le 2026-12-20.** Pas de commande `RefundPayment` (ADR-004) : un seul fait, `OrderCancelled`, portant un motif énuméré, et chaque participant décide seul de ce qu'il a à défaire. Une réponse d'échec arrivée au-delà de l'état qu'elle vise est une **contradiction**, pas un retard : DLT. Le remboursement garde le statut `AUTHORIZED` et ajoute `refund_id` — une compensation n'est pas un rollback —, et son idempotence tient en une seule instruction SQL |
| **P6-T7** | le balayage des commandes expirées, et le traitement des réponses en retard (§6.4) | **Fait le 2026-12-20.** `@Scheduled(fixedDelay)` sur son propre ordonnanceur, `for update skip locked` (l'inverse du verrou de `lock()` : n'importe quelle commande expirée fait l'affaire), borne lue avec l'horloge de la **base**, et **tous** les états non terminaux — une commande payée que le stock ne sert jamais est pire qu'une commande sans paiement. Une expiration n'ayant aucune enveloppe d'où partir, `EventEnvelope.continuing(...)` garde la corrélation et laisse le `causationId` **nul** : rien n'a causé cet événement. La mémoire de §6.4 vit dans la table qui porte déjà la décision, pour que la clé primaire arbitre |
| **P6-T8** | `correlationId` / `causationId` sur toute la chaîne, vérifiés de bout en bout dans Kafka UI | **Fait le 2026-12-21.** Le `causationId` manquait aux headers : `correlationId` seul donne le **groupe** d'une saga, pas son **arbre**. Header **absent** et non vide quand il n'y a pas de cause — l'absence est l'information, et elle distingue exactement les débuts de trace. L'audit a trouvé un trou : le rejeu depuis la DLT reconstruit son record à la main et aurait perdu le nouveau header sans qu'aucun test n'échoue. Vérifié sur les quatre topics par filtre CEL dans Kafka UI, sur les trois chemins de §5 **et** sur l'expiration |
| **P6-T9** | la fiche `docs/patterns/06-saga-choregraphiee.md` | **Fait le 2026-12-21.** La fiche compare chorégraphie et orchestration, et range les huit pièges d'ordre partiel payés pendant la phase. La factorisation annoncée depuis P6-T3 est faite, et elle n'a **pas** touché aux 27 déclarations `@KafkaListener` — `topics` exige des constantes de compilation. Ce qui est parti, c'est la constante `LISTENED_STAGES = 2` de chaque service : un invariant que personne ne vérifiait, remplacé par un contrôle qui lit le registre des conteneurs **par topic métier** |

### Note de P6-T2 : pourquoi le remboursement attend P6-T6

Le listener `OrderCancelled` → `PaymentRefunded` était annoncé ici dans la livraison de P6-T2.
Il en est retiré pour deux raisons constatées en écrivant le service.

1. **Rien ne publie encore `OrderCancelled`** — il naît en P6-T5. Un listener écrit maintenant ne
   serait vérifiable que par un message injecté à la main : on testerait le listener, pas la
   compensation.
2. **Un consumer ne lit aujourd'hui qu'UN type par topic.** `json.value.type` désigne une seule
   classe Java, et `shop.order.events.v1` portera `OrderPlaced` **et** `OrderCancelled`. Il faudra
   donc aiguiller sur l'en-tête `eventType` via `EventTypeRegistry`, c'est-à-dire un
   désérialiseur de routage dans `common-kafka` — une pièce d'infrastructure à part entière, qui
   servira aussi à `order-service` (le topic de paiement porte déjà deux types). Elle appartient à
   la tâche qui en a besoin, pas à celle-ci.

Ce que P6-T2 a **déjà** préparé pour ce remboursement : la colonne `authorization_id`, qui est la
seule chose qu'un remboursement annule, et la contrainte `payment_authorized_shape`, qui garantit
qu'une autorisation en porte toujours une.

### Ce qu'il faudra créer avant d'écrire une ligne de listener

- **9 records d'événements** dans `common-events`, plus leurs schémas JSON écrits **à la main**
  (ne jamais laisser Confluent dériver un schéma : CLAUDE.md §5).
- **Les sujets du Schema Registry**, pour chaque topic **et** ses dérivés `.retry-n` / `.dlt` —
  avec `TopicRecordNameStrategy`, le nom du topic fait partie du sujet.
- **Trois bases** (`payments`, `inventory`, `shipping`) avec les migrations partagées
  `V1__processed_event.sql` et `V2__outbox.sql`, et `spring.flyway.out-of-order: true` dès
  qu'un service ajoute ses propres migrations (`V100+`).
- **`@EnableScheduling`** sur chacun des trois services, sans quoi leur outbox ne publie rien et
  ne le dit pas.

---

## 8. Écarts actés par rapport au plan de `docs/TASKS.md`

1. **P6-T6 nommait `RefundPayment`**, une commande à l'impératif. Remplacée par le fait
   `PaymentRefunded`, déclenché par `OrderCancelled`. Raison : un topic d'événements ne transporte
   pas de commandes (CLAUDE.md §4), et un service qui *commande* à un autre réintroduit
   l'orchestration que ce projet refuse. Détail dans
   [ADR-004](adr/ADR-004-compensation-par-evenements.md).
2. **`StockReleased` s'ajoute** aux événements prévus : sans lui, une commande annulée *après* une
   réservation réussie (expiration, §5.3) laisserait du stock réservé pour toujours.
3. **Deux états de plus** que ce que le plan laissait supposer (`PENDING_STOCK`,
   `PENDING_SHIPMENT`) : « faire avancer l'agrégat jusqu'à `OrderCompleted` » suppose de savoir
   *où* il en est, et un seul état intermédiaire ne distingue pas « attend le stock » de
   « attend l'expédition » — donc ne permet pas de décider quoi compenser.
