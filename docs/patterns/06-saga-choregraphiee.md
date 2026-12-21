# 06 — Faire aboutir une transaction qui traverse cinq services, sans chef d'orchestre

> Phase 6. Code : les cinq services (`order`, `payment`, `inventory`, `shipping`, `notification`),
> `common-events/` (les 10 types d'événements), `common-kafka/.../reliability/`.
> Carte : [docs/saga-commande.md](../saga-commande.md).
> Décisions : [ADR-004](../adr/ADR-004-compensation-par-evenements.md),
> [ADR-005](../adr/ADR-005-projection-locale-et-attente-causale.md).

---

## Le problème

Une commande engage quatre domaines : le paiement, le stock, l'expédition, et l'état de la
commande elle-même. Chacun a sa base. Il n'y a **pas de transaction commune** — la phase 5 a déjà
établi qu'il n'en existe pas même entre une seule base et Kafka.

Il faut donc une suite d'étapes locales, chacune commitée séparément, et un moyen de revenir en
arrière quand l'une échoue. C'est une **saga**. Et une saga se coordonne de deux façons.

| | Orchestration | **Chorégraphie** |
|---|---|---|
| Qui décide | un orchestrateur central appelle les participants et attend leurs réponses | personne. Chacun observe des faits et en tire ses propres conséquences |
| Ce qui circule | des **commandes** (`ReserveStock`) | des **faits** (`StockReserved`) |
| Ajouter un participant | modifier l'orchestrateur | s'abonner à un topic. **Aucun code existant ne change** |
| Lire le déroulé | une classe, un `switch`, c'est écrit | il faut reconstruire l'arbre des causes |
| Changer l'ordre des étapes | éditer l'orchestrateur | éditer les abonnements de plusieurs services |
| Couplage | les participants ignorent la saga, l'orchestrateur les connaît tous | personne ne connaît personne, mais tout le monde connaît les **contrats** |
| Panne du coordinateur | la saga s'arrête | il n'y en a pas. Un participant mort accumule du retard et rattrape |

Ce dépôt prend la **chorégraphie**, et le choix n'est pas neutre : c'est le plus difficile des
deux à déboguer. C'est précisément pour cela — une orchestration cacherait sous un `switch` les
pièges que cette phase existe pour montrer.

La preuve de la propriété revendiquée, et pas seulement l'affirmation :
`notification-service` lit `shop.order.events.v1` dans son propre groupe et en tire des
compteurs. Les quatre autres services le mentionnent exactement **neuf** fois — neuf
commentaires, zéro ligne de code (`grep -ri notification */src/main`). Le couper ne casse rien,
le rallumer le fait rattraper.

---

## Le mécanisme

### Des faits, jamais des commandes

Un participant ne reçoit pas d'ordre. Il observe un fait dont il tire une conséquence qui le
regarde, et publie à son tour un fait sur **son** topic.

```
order     ──> OrderPlaced          (shop.order.events.v1,     clé orderId)
payment   ──> PaymentAuthorized    (shop.payment.events.v1,   clé orderId)
inventory ──> StockReserved × n    (shop.inventory.events.v1, clé sku)
shipping  ──> ShipmentCreated      (shop.shipping.events.v1,  clé orderId)
order     ──> OrderCompleted       (shop.order.events.v1,     clé orderId)
```

Personne ne répond à personne. `payment-service` n'a pas été appelé : il a **constaté** qu'une
commande existait. Nuance qui a l'air rhétorique et qui ne l'est pas — elle décide de la forme du
code. Un participant n'expose pas une méthode appelable, il expose une **réaction** ; c'est
pourquoi les cinq handlers ont, chacun écrit de son côté, exactement la même signature
(`DomainEventHandler`, cf. [la factorisation](#ce-que-la-factorisation-de-p6-t9-a-changé)).

### Les compensations sont des faits, elles aussi

Aucun `CancelPayment` ne circule. `order-service` publie `OrderCancelled`, et c'est
`payment-service` qui décide de rembourser, parce que c'est son métier (ADR-004). Conséquence
directe, visible dans la trace de P6-T8 : le remboursement est causé par l'**annulation**, pas
par la rupture de stock — `payment-service` n'a jamais lu `StockUnavailable`.

### L'ordre des étapes est un choix de conception

**Payer avant de réserver** rend le chemin « paiement refusé » gratuit : rien n'a été engagé,
rien n'est à défaire. Réserver d'abord obligerait à libérer du stock à chaque carte refusée.
L'ordre des étapes d'une saga se choisit en regardant **le coût des compensations**, pas le
confort du code.

### Une machine à états, pas une séquence

`order-service` ne suit pas un script. Il classe chaque réponse **par rapport à l'état courant**,
et il n'y a que trois cas :

| Cas | Décision | Pourquoi |
|---|---|---|
| l'état visé est celui qu'on a | appliquer | marche nominale |
| l'état visé est **devant** | **lever** une exception transitoire | l'événement est arrivé trop tôt. L'attente devient un étage de retry |
| l'état visé est **derrière** | ne rien faire, sortir normalement | relivraison d'un événement déjà appliqué |

**La dissymétrie est le cœur.** Sortir normalement d'un chemin où il restait du travail
laisserait la marque d'idempotence en place et bloquerait la commande pour toujours ; lever sur
une relivraison enverrait un événement sain en DLT en le faisant passer pour une panne.

---

## Les pièges d'ordre partiel

C'est ce que la chorégraphie coûte, et c'est la raison d'être de cette fiche.

### 1. Kafka n'ordonne rien entre deux topics

La seule garantie d'ordre de Kafka est **à l'intérieur d'une partition**. Quatre topics métier,
aucun ordre mutuel. `order-service` peut recevoir `ShipmentCreated` avant `PaymentAuthorized`,
et il le recevra : il suffit que les consumers des trois topics tournent sur trois threads
différents, ce qui est le cas nominal (constaté en P6-T5 : threads `#7`, `#6`, `#8`).

Le remède n'est pas de forcer l'ordre — on ne peut pas — mais de rendre l'arrivée précoce
**inoffensive** : l'événement trop tôt lève, part en `.retry-1`, y attend 5 s, puis 30 s en
`.retry-2`. L'attente causale est un **effet de bord** du mécanisme de retry de la phase 4
(ADR-005), pas une pièce nouvelle.

> **Le délai d'un étage est une échéance, pas une durée d'attente.** Il se compte depuis
> `x-origin-timestamp`. Rejouer un événement vieux d'une heure lui fait donc traverser
> `.retry-1`, `.retry-2` et la DLT **en 40 ms**, sans attendre une seconde. C'est voulu — sinon
> un message republié attendrait indéfiniment — mais cela rend l'attente causale **inopérante au
> rejeu**. Au rejeu, rejouer `shop.order.events.v1` **avant** les topics qui en dépendent.

### 2. Une commande à n lignes reçoit n réponses, sur n partitions

Les événements de stock sont clés sur le **`sku`**, pas sur l'`orderId` : c'est le stock d'un
article que plusieurs commandes se disputent, et c'est donc par `sku` que l'ordre doit être
garanti. Conséquence : une commande de 3 articles produit 3 `StockReserved` répartis sur
jusqu'à 3 partitions, dans un ordre quelconque. Mesuré en P6-T4 : partitions **2, 0 puis 1**.

L'expédition ne naît qu'au **dernier**. Il faut donc **compter**, et le comptage se fait sur des
`sku` **distincts** — clé primaire `(order_id, sku)` plus `on conflict do nothing` — jamais par
un compteur incrémenté. Un compteur atteindrait le total avec moins d'articles dès qu'un
événement est rejoué, et rien ne le dirait.

### 3. `containsAll` d'un ensemble vide est **vrai**

```java
servis.containsAll(attendus)   // true quand attendus est vide
```

Toute complétude exprimée par une inclusion d'ensembles a ce trou, et il est invisible : la
commande est déclarée « entièrement servie » dès le premier événement venu, passe à `COMPLETED`,
et un `OrderCompleted` part pour une commande dont rien n'a été servi.

Le cas n'est jamais théorique — il suffit que la liste attendue vienne d'une table alimentée par
une tâche **ultérieure**. Les 16 commandes de la base de développement, antérieures à P6-T5,
n'avaient aucune `order_line` : le rejeu a frappé **11 fois**. Tester l'ensemble vide
**explicitement**, et en faire un échec définitif plutôt qu'un réessai — une liste attendue vide
ne se remplira pas toute seule.

### 4. Une réponse en retard après un état terminal

Une autorisation de paiement peut sortir de `.retry-2` **après** que la commande a expiré et a
été annulée. Il faut une mémoire « cette commande est annulée », et **l'endroit où elle vit
décide de sa correction** :

- dans une **table à part**, la vérification redevient une lecture suivie d'une écriture. Deux
  threads — l'un traitant `OrderCancelled`, l'autre l'`OrderPlaced` sorti de `.retry-1` — lisent
  tous deux « rien en base », puis écrivent chacun leur ligne. Le client est débité **et** la
  commande annulée, sans plus aucun événement pour les relier ;
- logée dans la table qui porte **déjà la décision** (`payment`, `reservation`), la **clé
  primaire** arbitre : le `on conflict (order_id) do nothing` en place refuse l'autorisation
  tardive, sans une ligne de code de plus.

Corollaire désagréable : rendre `amount` et `currency` nullables pour ce statut oblige à
**ré-exprimer** dans la contrainte de forme les invariants des autres statuts, sinon ils
disparaissent en silence.

### 5. `on conflict (x) do nothing` ne désigne qu'**un** arbitre

Une **seconde** contrainte unique sur la même table fait **lever** l'instruction — et seulement
sous concurrence, ce qui est le pire des cas. `shipment` portait `order_id primary key` **et**
`shipment_id ... unique`, les deux dérivés l'un de l'autre.

En séquentiel : la pré-vérification sur l'arbitre trouve la ligne, ne fait rien, le test passe.
En concurrence : les deux insertions passent cette pré-vérification (aucune n'est encore
commitée), les deux insèrent, et la perdante bute sur l'index **non arbitré** —
`duplicate key value violates unique constraint "shipment_shipment_id_key"` au lieu de 0 ligne
écrite. L'appelant qui lit `update() == 1` comme « quelqu'un d'autre a gagné » reçoit une
`DuplicateKeyException` : transaction annulée et trajet par les étages de retry pour une
situation parfaitement normale.

La contrainte en trop ne faisait que **redire** ce que la clé primaire garantissait déjà. C'est
la redondance qui cassait le `do nothing`. Une seule contrainte unique par table servant
d'arbitre ; les autres unicités de fait passent par un index **non unique**, et un test le
vérifie (`pg_indexes`). **Seul un test concurrent sur une vraie base voit ce défaut.**

### 6. Le même événement, cinq groupes de consumers

Cinq services lisent les mêmes topics dans **cinq groupes différents** : chacun reçoit tout. La
table d'idempotence a donc une clé primaire **composite** `(event_id, consumer_group)`. Avec
`event_id` seul, le premier service à traiter un événement le marquerait pour tous les autres.

`source_topic` est journalisé mais **hors de la clé** : un record venu de `.retry-1` est le
*même* événement, et l'y mettre ferait rejouer l'effet à chaque étage.

### 7. Ajouter un type à un topic ne touche à aucune ligne de ses consumers

Et c'est pour cela qu'on l'oublie. `json.value.type` ne désigne qu'**une** classe. P6-T5 a
publié `OrderCompleted` sur `shop.order.events.v1` ; `payment-service` et `notification-service`
y étaient épinglés par `json.value.type: OrderPlaced`. Un événement parfaitement valide est parti
en DLT **en se faisant passer pour une panne** — le plus trompeur des symptômes, puisque toute la
mécanique de fiabilité fonctionne comme prévu.

Le symptôme est en plus **asymétrique** : le producteur va bien, ses tests passent, et c'est un
autre service qui saigne.

Remède : `EventTypeRoutingDeserializer`, qui aiguille sur l'en-tête `eventType` avec repli sur
`envelope.eventType` dans le payload. Plus un test de **configuration** par service — une
configuration ne se compile pas, donc rien d'autre ne la garde. Corollaire de méthode : après
avoir ajouté un type à un topic, `grep "topics = Topics.X"` fait partie de la tâche.

### 8. Un `@Scheduled` qui lève n'est jamais reprogrammé

Spring journalise l'exception et **abandonne** la tâche : plus aucun tour, pour toujours. Sur le
balayage des commandes expirées, cela veut dire que plus aucune commande n'expire — et le
symptôme est l'**absence** d'un événement, donc personne ne vient s'en plaindre. Toute méthode
`@Scheduled` attrape ses `RuntimeException` et les journalise elle-même.

---

## Le code clé

### Le verrou de transition : `for update` **sans** `skip locked`

```sql
select ... from orders where order_id = ? for update
```

L'outbox prend `for update skip locked` parce que n'importe quelle ligne en attente fait
l'affaire. Ici, non : trois threads de conteneur peuvent traiter trois événements de la **même**
commande en parallèle, et sauter la ligne verrouillée reviendrait à perdre une transition.

Pour le stock, même raison et un motif de plus : les articles sont **nommés**, donc sauter une
ligne verrouillée ferait conclure à une rupture alors que l'article existe. Et l'`order by sku`
dans la requête de verrouillage est ce qui rend l'interblocage impossible entre deux commandes
qui partagent des articles — deux transactions qui verrouillent A puis B ne peuvent pas se
croiser. Le garder dans la requête **et** chez l'appelant : la redondance est le filet.

### La trace : `correlationId` groupe, `causationId` ordonne

```
OrderPlaced       5e1ab132  cause = (header absent)
PaymentAuthorized 5a94c208  cause = 5e1ab132
StockReserved     7560e352  cause = 5a94c208   SKU-1  p2
StockReserved     28896927  cause = 5a94c208   SKU-3  p1
ShipmentCreated   bb4db4d4  cause = 28896927   (le dernier des deux)
OrderCompleted    2233ceba  cause = bb4db4d4
```

Le `correlationId` seul donne le **groupe** d'une saga, pas son **arbre**. Les deux
`StockReserved` sont sur des partitions **différentes** : l'arbre dit qu'ils sont frères, ce que
l'ordre des offsets ne peut pas dire.

Les quatre champs de l'enveloppe voyagent en **headers Kafka**, ce qui permet de remonter
l'arbre sans désérialiser — donc sans résoudre le schéma, donc sans disposer de la classe Java.
Le `causationId` est **absent**, jamais vide, quand rien n'a causé l'événement : une chaîne vide
se lirait « cause inconnue », donc « une cause existe, on l'a perdue ». L'absence est
l'information, et c'est elle qui isole les débuts de trace.

---

## Ce que la factorisation de P6-T9 a changé

Cinq services, **27** méthodes `@KafkaListener`. L'attribut `topics` exige des constantes de
compilation : ni boucle, ni liste calculée, ni héritage ne peuvent réduire ces 27 déclarations.
Elles restent écrites à la main, et c'est irréductible.

Ce qui a été mis en commun, ce sont les deux choses qui se **redisaient sans être vérifiées** :

**Le corps d'un étage de retry** → `RetryStageSupport.processRetryRecord`. Trois lignes recopiées
cinq fois, ce n'est pas le problème ; le problème est que la **règle** l'était avec elles. Un
sixième service qui appellerait son handler sans `requireDue` compilerait, passerait ses tests,
et traiterait chaque réessai immédiatement : les étages existeraient encore dans l'infra mais
n'attendraient plus rien. Une panne de temporisation ne produit **aucune erreur** — seulement des
trajets vers la DLT pour des dépendances qui allaient revenir.

**La vérification du câblage** → `RetryStageWiringValidator`. Chaque service portait
`LISTENED_STAGES = 2` et un commentaire « doit rester égal au nombre de méthodes de retry ».
C'était un invariant que **personne ne vérifiait** :

- supprimer une méthode `@KafkaListener` laissait la constante à 2, le contrôle passait, et
  l'étage orphelin bloquait sa partition — le défaut même que la constante prétendait empêcher ;
- pire, un nombre ne dit rien de **quels** topics. Un service qui écoute deux topics métier et
  oublie le `.retry-2` de l'un des deux compte toujours deux étages, et tout a l'air juste.

Le validateur lit le **registre des conteneurs**, qui porte les topics réellement demandés par
les `@KafkaListener` du contexte, et vérifie **par topic métier** que les étages `1..n` y sont
tous. Il tourne dans un `SmartLifecycle` de phase 0, donc avant que
`KafkaListenerEndpointRegistry` (phase `2147483547`, vérifiée par `javap -c`) ne démarre ses
conteneurs.

**Et la phase ne suffisait pas.** Première version : le registre injecté au constructeur. Le
garde-fou levait bien — mais *après* que les neuf conteneurs se soient abonnés, visible dans la
trace (neuf `Subscribed to topic` sur `main`, puis l'échec). `DefaultLifecycleProcessor.doStart`
démarre d'abord les **dépendances** du bean (`getDependenciesForBean`), **quelle que soit leur
phase** : injecter le registre en faisait une dépendance, donc le démarrait d'abord. Le remède
est de le résoudre **dans** `start()` — un `ObjectProvider` côté configuration, un `Supplier`
côté validateur. La trace de démarrage est ensuite passée de **2 185 à 124 lignes** : plus aucun
consumer n'est créé avant l'échec.

> **La leçon, qui dépasse ce dépôt** : une constante accompagnée d'un commentaire « doit rester
> égale à » est un invariant **non vérifié** qui se présente comme une vérification. Elle est
> pire que pas de contrôle du tout, parce qu'elle fait croire que la question est réglée.

---

## Comment le casser, pour voir l'échec

| Sabotage | Ce qu'on observe |
|---|---|
| supprimer une méthode `@KafkaListener` d'étage | le contexte **ne démarre pas** : `aucun listener pour shop.x.events.v1.retry-2 : un echec y serait republie en boucle, partition bloquee`. Avant P6-T9, le service démarrait et l'étage dormait |
| retirer `requireDue` de `processRetryRecord` | aucune erreur. Les réessais partent immédiatement, et une dépendance brièvement tombée envoie ses événements en DLT. **Visible seulement par le test** |
| `eda.reliability.stage-delays=5s` (un seul délai) | le contexte ne démarre pas : un listener existe pour `.retry-2`, aucun délai ne le couvre |
| vider `order_line` avant de rejouer `shop.inventory.events.v1` | `OrderCompleted` pour une commande dont rien n'a été servi — le piège n°3 |
| remettre `shipment_id ... unique` sur `shipment` | rien en séquentiel ; `DuplicateKeyException` sous le test concurrent |
| publier un nouveau type sur un topic sans toucher aux consumers | l'événement part en DLT en se faisant passer pour une panne. **Le producteur va bien** |
| arrêter `shipping-service` et attendre `SAGA_TIMEOUT` | `OrderCancelled` (cause absente), puis `PaymentRefunded` et `StockReleased` causés par elle |

Les deux lignes de configuration (`stage-delays`) ont été vérifiées **sur le vrai broker**, le
2026-12-21 : un seul délai déclaré, et `order-service` refuse de démarrer sur
`Failed to start bean 'retryStageWiringValidator'`, en nommant les trois `.retry-2` fautifs. Les
autres lignes du tableau sont établies par leurs tests, et la première par raisonnement : avant
P6-T9, le contrôle comparait la configuration à une constante, et supprimer une méthode ne change
ni l'une ni l'autre.

Pour arrêter un service : `mvnw spring-boot:run` **fork**e l'application dans un `java` fils.
Tuer le processus dont la ligne de commande contient `<x>-service` arrête Maven, et le service
continue de consommer. Tuer le fils (sa ligne de commande porte `-XX:TieredStopAtLevel=1`), puis
**attendre l'état `Empty`** du groupe avant tout `--reset-offsets` : un consumer tué de force
reste membre ~45 s, faute de `LeaveGroup`.

---

## Comment vérifier

```powershell
./mvnw clean verify -Pintegration
```

```powershell
./mvnw -pl order-service spring-boot:run -Dspring-boot.run.profiles=lab
```

Trace d'une saga de bout en bout, dans Kafka UI — le filtre est du **CEL**, et la variable
s'appelle `record` :

```
record.headers["correlationId"] == "<eventId de l'OrderPlaced racine>"
```

La syntaxe Groovy `headers['x'] == 'y'` de toutes les captures d'écran qui traînent renvoie
`undeclared reference to 'headers'` en **400 sur `POST /smartfilters`** : dans l'interface, la
boîte de dialogue reste simplement ouverte, sans un mot, et on croit à un clic raté.

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

---

## Ce que cette phase ne couvre pas

- **L'exactly-once.** Les publications de la saga passent par l'outbox (au moins une fois) et
  l'idempotence consumer. Les transactions Kafka arrivent en phase 7, et elles ne couvriront
  toujours pas les effets de bord externes.
- **Le `correlationId` dans le MDC des logs.** La trace se lit dans Kafka UI, pas dans les
  journaux. Phase 11.
- **La notification réelle.** `notification-service` compte, il ne notifie pas. Read-side,
  phase 7.
- **L'annulation d'une expédition déjà créée.** `shipping-service` ne réagit pas à
  `OrderCancelled` : une fois le colis parti, la compensation n'est plus logicielle.
- **L'authentification.** L'infra locale est en PLAINTEXT, sans authentification, et tous les
  ports sont liés à `127.0.0.1` pour cette raison. Phase 12.
