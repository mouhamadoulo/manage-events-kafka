# Design — Phase 5 : outbox transactionnel

Date : 2026-11-28
Tâches couvertes : **P5-T1 à P5-T6** de [docs/TASKS.md](../../TASKS.md)
Statut : **approuvé par l'utilisateur le 2026-11-28** — ordre par séquence, quarantaine par agrégat, 202 sans partition ni offset
Révision : **v2**, après relecture à contexte frais (§11 liste ce que la relecture a changé)

---

## 1. Intention et pourquoi

`order-service` fait aujourd'hui ceci, et c'est faux :

```java
String orderId = "order-" + UUID.randomUUID();
OrderPlaced event = OrderPlaced.of(orderId, customerId, lines, currency);
eventPublisher.publish(Topics.ORDER_EVENTS, event);   // et rien en base
```

Rien n'est persisté, donc il n'y a pas encore de dual-write — mais dès qu'on ajoute l'état, le
problème apparaît et **aucune configuration de producteur ne le résout**. Deux ressources
transactionnelles distinctes, Postgres et Kafka, et pas de transaction commune :

| Ordre | Ce qui casse |
|---|---|
| base d'abord, puis `send()` | crash entre les deux → commande en base, **événement jamais publié**. Les consumers ne savent rien. |
| `send()` d'abord, puis base | crash entre les deux → événement publié, **commande inexistante**. Les consumers réagissent à un fait qui n'a pas eu lieu. |

Le javadoc de `KafkaEventPublisher` l'annonce depuis la phase 3 : « si l'envoi échoue après que
la commande a été acceptée, il n'y a rien pour rattraper — c'est le dual-write problem ».

La réponse n'est pas de rendre l'envoi plus fiable. C'est de **n'avoir qu'une seule
ressource** : l'événement est écrit dans la même base, dans la même transaction que l'état, et
un processus séparé le publie ensuite.

## 2. Objectifs

1. Le problème est **démontré par un test** avant d'être résolu (P5-T1) : état committé,
   événement perdu.
2. État et événement sont écrits dans **une seule transaction**. Un crash n'importe où laisse
   la base cohérente.
3. Tout événement écrit est publié **au moins une fois**, ou **mis en quarantaine de façon
   visible** (§7.6). La nuance n'est pas une concession : un événement que le contrat refuse ne
   peut pas être publié, et prétendre le contraire rendrait l'objectif faux.
4. L'ordre par agrégat est **préservé** de l'écriture à la publication — et il l'est par une
   séquence explicite, pas par la clé primaire (§7.4, et §11 point 1 pour la raison).
5. On sait dire, à tout instant, depuis combien de temps le plus vieux événement non publié
   attend.

## 3. Non-objectifs

- **Pas de CDC / Debezium.** ADR-003 dira pourquoi : un connecteur Kafka Connect à exploiter,
  un slot de réplication à surveiller, et surtout un mécanisme que l'on n'écrit pas et dont
  on n'apprend donc rien ici. Le polling est le même pattern, lisible.
- **Pas d'exactly-once.** L'outbox garantit *au moins une fois* ; la déduplication reste
  côté consumer (phase 4, `processed_event`). C'est la combinaison des deux qui donne
  l'effet-une-fois, pas l'outbox seule.
- **Pas d'event sourcing.** L'entité `Order` de cette phase stocke un **état**. La phase 8 la
  remplace par son histoire (P8-T1, P8-T2). Elle est donc volontairement maigre.
- **Pas d'observabilité générale.** Une seule métrique ici, celle que P5-T5 demande. Prometheus
  et Grafana sont la phase 11.
- **Pas de transaction Kafka.** Phase 7.
- **Pas d'outbox dans les 5 services de la saga.** La mécanique est réutilisable, mais seul
  `order-service` l'utilise en phase 5.

## 4. Anti-objectifs

- Une outbox qui **réordonne** les événements d'un même agrégat. Ce serait casser la seule
  garantie d'ordre de Kafka, celle sur laquelle les phases 1 à 4 sont construites, pour gagner
  du débit dont ce labo n'a pas besoin.
- Une transaction métier qui dépend du **Schema Registry** ou du **broker**. L'outbox existe
  précisément pour les sortir du chemin critique ; les y réintroduire par la sérialisation
  annulerait le bénéfice.
- Une table outbox qui **grossit sans fin**. Une ligne publiée et jamais purgée est une fuite
  lente, invisible jusqu'au jour où elle ne l'est plus.
- Un publisher qui perd une ligne en cas de crash **pendant** la publication. Mieux vaut
  publier deux fois (le consumer déduplique) que marquer publié trop tôt.

## 5. Contraintes trouvées dans le projet

| Contrainte | Conséquence |
|---|---|
| `order-service` n'a **aucune** persistance : ni JPA, ni `DataSource`, ni Flyway | Tout est à ajouter. C'est le second service du projet à avoir une base, après `notification-service`. |
| La base `orders` existe déjà (`infra/postgres/init-databases.sh`) | Rien à ajouter au compose. |
| `common-kafka` porte déjà `db/migration/shared/V1__processed_event.sql`, **versions 1-99 réservées au partagé** | L'outbox est partagée (phase 6) → `V2__outbox.sql` au même endroit. |
| `spring-boot-starter-jdbc` et `spring-boot-starter-flyway` sont `<optional>` dans `common-kafka` | `order-service` doit les redéclarer, comme `notification-service`. Et `flyway-core` seul ne suffit pas (piège CLAUDE.md §5). |
| Flyway **écarte une sous-location** d'une autre location | Les emplacements restent frères. |
| `OrderPlaced` est un record immuable de `common-events`, et son schéma JSON est **fermé** (`additionalProperties: false`) | Le payload stocké doit correspondre exactement au contrat. Aucun champ technique ajouté dedans. |
| `EventJsonSchemaSerializer` impose le schéma du fichier et `json.fail.invalid.schema=true` | La sérialisation au moment de publier valide le contrat. Une ligne hors contrat échoue à la publication, pas à l'écriture. |
| `KafkaEventPublisher.publish()` est synchrone et lève `EventPublicationFailedException` → 503 | Le publisher outbox ne peut pas réutiliser ce chemin tel quel : un échec ne doit pas devenir une réponse HTTP, il doit laisser la ligne non publiée. |
| Les headers `eventId` / `eventType` / `correlationId` sont un élément de contrat (`EventHeaders`) | Ils doivent être reconstitués à la publication, donc stockés. |
| Phase 4 : `processed_event` déduplique par `(event_id, consumer_group)` | Une publication en double est **sans effet métier**. C'est ce qui rend « au moins une fois » acceptable. |
| CLAUDE.md §4 : Lombok toléré sur les entités JPA uniquement | L'entité `Order` peut l'utiliser ; les records d'événements non. |
| `server.address` lié au loopback (P4-T7) | Rien à changer. |

## 6. Approches considérées

### A — Polling, publisher mono-thread *(retenue)*

Une table `outbox` écrite dans la transaction métier, et un `@Scheduled` qui lit par lots
`order by id` avec `FOR UPDATE SKIP LOCKED`, publie, puis marque `published_at`.

- **Pour** : un seul mécanisme à comprendre, tout en SQL lisible. `SKIP LOCKED` empêche deux
  instances du service de publier la même ligne. L'ordre par agrégat est préservé puisqu'un
  seul thread publie, dans l'ordre des `id`.
- **Contre** : débit borné par un lot à la fois, et latence bornée par l'intervalle de polling.
  Les deux seront **mesurés** et écrits dans la fiche plutôt que supposés.

### B — Polling parallèle par agrégat

Lots groupés sur `aggregate_id`, un thread par agrégat.

- **Pour** : ordre préservé *et* débit supérieur.
- **Contre** : la requête de verrouillage devient retorse (`SKIP LOCKED` sur un sous-ensemble,
  ou verrou consultatif Postgres), pour un gain de débit dont ce labo n'a aucun besoin. Le
  coût est pédagogique : la requête devient le sujet au lieu du pattern.

### C — CDC (Debezium)

Lecture du WAL Postgres par un connecteur Kafka Connect.

- **Pour** : aucune latence de polling, aucune charge de lecture sur la table.
- **Contre** : c'est un mécanisme qu'on **n'écrit pas**. Il faut exploiter Kafka Connect, un
  slot de réplication, et un transformateur de messages. On n'apprendrait pas l'outbox, on
  apprendrait Debezium. ADR-003 le documente comme la réponse de production.

**Décision (de l'utilisateur, 2026-11-28) : approche A, publisher mono-thread.** L'ordre par
agrégat est la garantie sur laquelle tout le projet repose depuis P1-T4 ; le débit n'est pas un
objectif de ce labo. C'est aussi, au fond, ce que fait Debezium : un seul lecteur ordonné.

## 7. Conception

### 7.1 Vue d'ensemble

```
POST /orders
  │
  ├─ UNE SEULE transaction Postgres (base orders), JpaTransactionManager
  │     insert into orders  (l'etat, via JPA)
  │     insert into outbox  (l'evenement en JSON, via JdbcClient, ?::jsonb)
  │                         avec aggregate_sequence = max(sequence) + 1 sur cet agregat
  │   commit  ← a partir d'ici, l'evenement SERA publie, ou mis en quarantaine visible
  │
  └─ 202 Accepted : orderId + eventId. Ni partition ni offset : ils n'existent pas encore.

@Scheduled(scheduler = "outboxScheduler", fixedDelay = 500ms)   ← un thread, NOMME
  │
  ├─ pg_try_advisory_lock : une seule instance publie (sinon l'ordre tombe)
  │
  ├─ lire les candidats (transaction courte, lecture seule) :
  │    published_at is null, quarantined_at is null,
  │    agregat sans ligne en quarantaine,
  │    et sequence CONTIGUE par agregat  ← la vraie garantie d'ordre
  │
  └─ pour chaque candidat, dans l'ordre, UNE TRANSACTION PAR LIGNE :
        select ... where id = ? for update skip locked
        reconstituer l'evenement typé depuis event_type + payload
        publier (serialisation JSON Schema ICI, pas a l'ecriture), attendre l'accuse
        update outbox set published_at = clock_timestamp() where id = ?
      echec -> attempts++, last_error, et on ARRETE cet agregat
               au-dela de max-attempts -> quarantined_at, l'agregat est mis de cote

@Scheduled(fixedDelay = 1h)   purge outbox (7j) et processed_event (30j)
Gauges                        age du plus vieux non publie, file, quarantaines
```

### 7.2 P5-T1 — démontrer le problème

**Avant** d'écrire l'outbox. Un test qui prouve la perte :

- `PlaceOrderService` gagne une variante `placeOrderWithDualWrite(...)` sous profil `lab`,
  qui écrit l'état *puis* publie — l'ordre naïf.
- **Pas de `@Transactional` autour des deux.** La variante utilise un `TransactionTemplate`
  **fermé avant** l'envoi : sinon l'exception du publisher annulerait l'écriture et le test
  démontrerait l'inverse de ce qu'il prétend.
- Le test remplace l'`EventPublisher` par un double qui lève, après le commit de la base.
- Assertions, **depuis une autre connexion** : la commande **est** en base, et **aucun**
  événement n'est parti.

C'est le seul endroit du projet où l'on écrit volontairement le mauvais code, et il reste sous
profil `lab` avec un javadoc qui dit pourquoi. La fiche 05 s'appuie sur ce test.

> Écart avec le plan de phase : le test n'a pas besoin d'un vrai crash de JVM. Un publisher qui
> lève après le commit produit **le même état observable** — base écrite, rien publié — et il
> est reproductible, ce qu'un `System.exit()` n'est pas. La fiche le dira explicitement.

### 7.3 P5-T2 — la table

`common-kafka/src/main/resources/db/migration/shared/V2__outbox.sql` :

```sql
create table outbox (
    id                 bigserial   primary key,
    aggregate_id       text        not null,
    aggregate_sequence bigint      not null,
    event_type         text        not null,
    event_id           uuid        not null,
    correlation_id     text        not null,
    partition_key      text        not null,
    topic              text        not null,
    payload            jsonb       not null,
    created_at         timestamptz not null default now(),
    published_at       timestamptz,
    attempts           int         not null default 0,
    last_error         text,
    quarantined_at     timestamptz,

    constraint outbox_aggregate_sequence_unique unique (aggregate_id, aggregate_sequence)
);

-- File d'attente : ne contient QUE les lignes a publier, donc quelques lignes, pas l'historique.
create index outbox_pending_idx
    on outbox (aggregate_id, aggregate_sequence)
    where published_at is null and quarantined_at is null;

-- Age du plus vieux non publie : servi par cet index, sans scan de la file.
create index outbox_pending_age_idx
    on outbox (created_at)
    where published_at is null and quarantined_at is null;

-- Purge : sans cet index, le delete horaire scanne toute la table.
create index outbox_published_idx on outbox (published_at) where published_at is not null;
```

| Colonne | Pourquoi |
|---|---|
| `id bigserial` | Clé technique et ordre de **lecture** à l'intérieur d'un agrégat. Ce n'est **pas** la garantie d'ordre : voir `aggregate_sequence`. |
| `aggregate_sequence` | **La garantie d'ordre.** Attribuée dans la transaction métier, contiguë par agrégat. Le publisher ne publie que des séquences contiguës : s'il voit la 2 sans la 1, il attend. La contrainte d'unicité `(aggregate_id, aggregate_sequence)` est exactement celle que P8-T1 imposera à l'event store — cette colonne n'est donc pas jetable, contrairement à l'entité JPA. |
| `aggregate_id` | Groupe les séquences, et permet la mise de côté d'un agrégat entier en cas de quarantaine. |
| `event_type` | Retrouver la classe Java à la publication. Le payload seul ne dit pas quoi construire. |
| `event_id`, `correlation_id` | Reconstituer les headers de contrat (`EventHeaders`), que le payload ne porte pas en tant que headers. |
| `partition_key` | **Ne pas la recalculer.** `DomainEvent.partitionKey()` est une méthode : si sa règle change, les lignes déjà écrites doivent partir sur la partition décidée à l'écriture. |
| `topic` | La destination est décidée par l'écrivain, pas par le publisher. |
| `payload jsonb` | Le contrat, lisible par un humain. `jsonb` et non `text` : Postgres valide que c'est du JSON. **Piège d'implémentation** : un `setString` sur une colonne `jsonb` échoue (`column is of type jsonb but expression is of type character varying`) — l'`INSERT` porte donc `?::jsonb`. |
| `published_at` null | Marqueur d'état. Pas de colonne `status` : deux représentations du même fait divergent toujours. |
| `attempts`, `last_error`, `quarantined_at` | §7.6. Sans elles, une seule ligne impossible à publier arrête **toute** l'outbox sans laisser de trace de la cause. |
| index **partiels** | Les trois requêtes de la phase — publier, mesurer l'âge, purger — ont chacune le sien. Un index partiel sur la file ne contient que la file. L'index de purge, lui, porte sur l'historique : c'est le prix de la purge, et il est payé une fois par heure. |

> **Écart avec `docs/TASKS.md`**, à acter : P5-T2 prévoit une colonne `headers`. Le design la
> remplace par des colonnes explicites (`event_id`, `correlation_id`, `partition_key`, `topic`).
> Raison : un blob de headers sérialisés n'est ni interrogeable ni vérifiable, et les trois
> headers de contrat sont connus et stables (`EventHeaders`). `docs/TASKS.md` est mis à jour
> dans le commit de T2 (règle 2 de CLAUDE.md).

### 7.4 P5-T3 — une seule transaction

- Entité JPA `OrderEntity` (table `orders`), **volontairement maigre** : `orderId` (PK, `text`),
  `customerId`, `status`, `totalAmount`, `currency`, `createdAt`. Remplacée en phase 8.
  DDL par migration **locale** à `order-service` : `db/migration/order/V100__orders.sql`.
  Emplacement **frère** de `db/migration/shared`, jamais imbriqué (Flyway écarte une
  sous-location), et version ≥ 100 puisque 1-99 sont réservées au partagé.
- `OutboxWriter` dans `common-kafka` : `long write(String topic, DomainEvent event)`, un
  `INSERT ... ?::jsonb` par `JdbcClient`, qui attribue `aggregate_sequence` par
  `coalesce(max(aggregate_sequence), 0) + 1` sur l'agrégat, **dans la transaction**. La
  contrainte d'unicité fait échouer deux transactions concurrentes sur le même agrégat : l'une
  rejoue, ce qui est le comportement voulu.
- `PlaceOrderService.placeOrder(...)` devient `@Transactional` **public** : l'insert de
  l'entité et l'insert dans l'outbox sont dans la même transaction, sur la même `DataSource`.

**Quel gestionnaire de transactions, et pourquoi ça compte.** `order-service` déclare
`spring-boot-starter-data-jpa`, donc le gestionnaire actif est `JpaTransactionManager`. C'est
lui qui lie la connexion JDBC sous la clé de la `DataSource`, et c'est **pour cette raison** que
le `JdbcClient` de l'outbox rejoint la transaction d'Hibernate. Avec un
`JdbcTransactionManager` seul — ce que donne `starter-jdbc` sans JPA, comme dans
`notification-service` — Hibernate ne rejoindrait pas, et les deux écritures seraient dans deux
transactions. Un test vérifie donc **quel** gestionnaire est actif et qu'il n'y a qu'une seule
`DataSource` : c'est l'hypothèse dont dépend tout le reste de la phase.

**Ce que les tests T1 et T3 doivent prouver, et comment ils échouent à le prouver si on n'y
fait pas attention.** Les deux sont *la* démonstration pédagogique de la phase ; mal écrits,
ils sont verts et ne prouvent rien.

- **T3** (« un échec après l'insert outbox annule aussi l'insert de la commande ») : JPA écrit
  en **différé**. L'`INSERT` de l'outbox part tout de suite, celui de `orders` est flushé au
  commit. Le test pourrait donc passer alors que l'`INSERT orders` n'a jamais atteint la base —
  il ne prouverait rien. Le test force un `flush()` avant l'échec, et vérifie l'état depuis une
  **autre connexion**, hors de la transaction.
- **T1** (démonstration de la perte) : l'état doit être **réellement committé** avant que la
  publication échoue. Si la méthode fautive était `@Transactional` autour des deux opérations,
  l'exception annulerait tout et le test démontrerait l'inverse de ce qu'il prétend. La variante
  naïve utilise donc un `TransactionTemplate` **fermé avant** l'envoi, et la vérification se
  fait depuis une autre connexion.

> WHY `JdbcClient` pour l'outbox alors que l'entité est en JPA : l'outbox n'a pas de cycle de
> vie d'entité, pas de relation, et elle est relue par un `select ... for update`. En faire une
> entité ajouterait un contexte de persistance à vider pour rien et masquerait le `jsonb`. Le
> point à comprendre est justement que **la transaction est celle de la base**, pas celle de
> l'ORM — à condition que le gestionnaire soit celui qui les relie.

### 7.5 P5-T4 — le publisher

```java
@Scheduled(fixedDelayString = "${eda.outbox.poll-interval:500ms}", scheduler = "outboxScheduler")
public void publishPending()        // PUBLIC, voir ci-dessous
```

**Un thread, nommé explicitement.** `@Scheduled(scheduler = "outboxScheduler")` — l'attribut
existe depuis Spring 6.1 (vérifié par `javap` sur spring-context 7.1.0). Le bean
`outboxScheduler` est un `ThreadPoolTaskScheduler` à **un seul thread**, déclaré par la
configuration de l'outbox.

> WHY le nommer au lieu de laisser Boot décider : le `taskScheduler` de Boot n'est créé que
> s'il n'existe **aucun** autre bean `TaskScheduler`. Or `ConsumerReliabilityConfiguration` de
> la phase 4 déclare déjà `retryPauseScheduler`. Aujourd'hui `order-service` ne l'importe pas,
> donc ça marcherait par chance — mais dès la phase 6, un service qui importe la fiabilité
> *et* l'outbox ferait tourner le polling sur le thread de reprise des partitions, où un envoi
> bloqué retarderait les `resume`. La garantie d'ordre ne doit pas dépendre d'un défaut.
> `@EnableScheduling` est posé par le **service**, pas par `common-kafka` : activer
> l'ordonnancement d'un service est une décision du service.

**La méthode est `public`, et ce n'est pas du style.** `@Transactional` sur une méthode non
publique est **silencieusement ignoré** : `publicMethodsOnly` vaut `true` dans le constructeur
par défaut de `AnnotationTransactionAttributeSource` (vérifié au bytecode, spring-tx 7.1.0). Le
publisher tournerait alors sans transaction et sans verrou, donc sans aucune des garanties de
cette phase, et rien ne le signalerait.

**Une transaction par ligne, pas par lot.**

```
publishPending()                       ← pas de @Transactional ici
  │
  ├─ lire la liste des candidats (transaction courte, en lecture seule)
  │    les lignes publiables : sequence contigue par agregat, hors quarantaine
  │
  └─ pour chaque candidat, dans l'ordre :
        publishOne(id)                 ← @Transactional, UNE ligne
           select ... where id = ? for update skip locked
           verifier que la sequence est toujours la suivante attendue
           publier, en attendant l'accuse
           update outbox set published_at = clock_timestamp() where id = ?
        si echec -> enregistrer attempts/last_error, et ARRETER cet agregat
```

> WHY une transaction par ligne : la version v1 annulait tout le lot si la n-ième ligne
> échouait. Une ligne empoisonnée en position 100 faisait alors republier les 99 précédentes
> **à chaque tour de polling**, indéfiniment. La phase 4 déduplique l'effet métier, pas le
> débit : le topic, la rétention et le lag des consumers encaissaient un flot permanent que
> rien n'arrêtait, et la métrique d'âge ne le montrait pas.

**`clock_timestamp()` et non `now()`.** `now()` est l'heure de **début de transaction** : avec
un lot, les 100 lignes recevraient le même `published_at`, qui ne serait l'instant de
publication d'aucune. Sans importance ici puisqu'on commite par ligne, mais la raison est à
écrire — c'est le genre de détail qui ment dans un diagnostic.

**Ce qui borne la transaction pendant l'envoi.** La transaction Postgres reste ouverte pendant
l'appel réseau à Kafka **et** pendant la résolution du schéma. Avec la configuration actuelle
d'`order-service` (`delivery.timeout.ms: 120000`, `max.block.ms` au défaut de 60 s), une seule
ligne en échec tiendrait une connexion Hikari et un verrou de ligne pendant **deux minutes**,
toutes les 500 ms. Le publisher a donc **son propre producteur**, aux horloges courtes :
`max.block.ms` 2 s, `request.timeout.ms` 3 s, `delivery.timeout.ms` 5 s, plus un
`@Transactional(timeout = 10)`. Chaque valeur est commentée dans l'`application.yml` avec son
effet et son défaut (règle 4 de la section pédagogie).

> À dire dans la fiche, parce que c'est contre-intuitif : l'outbox sort le broker et le registre
> du chemin critique de la **transaction métier**, pas du système. La transaction du
> *publisher*, elle, dépend des deux. Ce qu'on a gagné, c'est que le client HTTP n'attend plus
> dessus, et qu'un échec ne perd plus l'événement.

**Une seule instance publie.** `SKIP LOCKED` empêche deux instances de publier la même ligne,
mais il ne préserve pas l'ordre : l'instance B saute les lignes verrouillées par A et publie
donc des séquences postérieures avant elles. Le publisher prend donc un
`pg_try_advisory_lock` au début de `publishPending()` : la seconde instance ne fait rien et
réessaiera au tour suivant. C'est une élection de leader en une ligne de SQL, sans dépendance
supplémentaire. `SKIP LOCKED` reste, comme deuxième ceinture.

**Reconstitution de l'événement.** `EventTypeRegistry` dans `common-events` :
`eventType → Class<? extends DomainEvent>`, déclaré explicitement et non par scan de classpath —
un scan ferait dépendre le contrat de ce qui se trouve sur le classpath. La phase 8 (P8-T8,
upcasting v1 → v2) étendra ce registre.

**Avec quoi il publie.** `EventPublisher` et `KafkaEventPublisher` vivent aujourd'hui dans
`order-service`, et `common-kafka` ne peut pas en dépendre. L'abstraction de publication
**déménage dans `common-kafka`** (commit de refactor, étape 0 de §9) : c'est de toute façon sa
place, puisque les 5 services de la saga en auront besoin en phase 6. Reconstituer
`ProducerRecord` + headers dans `common-kafka` dupliquerait la pose des headers de contrat —
exactement la dérive que `KafkaEventPublisher` documente comme à éviter.

**Octets identiques.** Le payload est écrit en JSON par l'`ObjectMapper` de Boot (Jackson 3,
`tools.jackson`) et relu par lui. Un test compare les octets publiés **via l'outbox** à ceux
publiés en direct : CLAUDE.md §5 documente deux pièges qui frappent ici — un `Instant` écrit en
timestamp décimal au lieu d'ISO-8601 change silencieusement le type d'un champ du contrat déjà
enregistré (`occurredAt`, `format: date-time`), et un accesseur dérivé ajoute un champ fantôme
refusé par `additionalProperties: false`. Le schéma étant fermé, l'erreur ne se verrait qu'à la
publication, après le commit — donc sous la forme d'une ligne en quarantaine.

### 7.6 Quarantaine, purge et métriques

**Quarantaine (décision de l'utilisateur, 2026-11-28).** Une ligne peut être impossible à
publier, et les cas sont réels dans ce dépôt : payload refusé par
`json.fail.invalid.schema=true`, `event_type` absent du registre (déploiement plus ancien, ou v2
de la phase 8), sujet non enregistré au Schema Registry (`auto.register.schemas=false`, et le
piège `TopicRecordNameStrategy` de CLAUDE.md §5).

- Chaque échec incrémente `attempts` et écrit `last_error` (tronqué), **dans sa propre
  transaction**, pour que la trace survive à l'échec.
- Au-delà de `eda.outbox.max-attempts` (défaut 10), la ligne reçoit `quarantined_at` : elle
  n'est plus retentée.
- **Son agrégat est mis de côté avec elle.** Publier les lignes suivantes du même agrégat
  casserait l'ordre, c'est-à-dire la garantie que toute la phase construit. La requête de
  candidats exclut donc tout agrégat qui a une ligne en quarantaine.
- Métrique `eda.outbox.quarantined` (compteur) et log `ERROR` au passage en quarantaine. Sortir
  de quarantaine est une **opération humaine** : corriger la cause, puis remettre
  `quarantined_at` et `attempts` à zéro. Un endpoint de reprise serait l'équivalent du rejeu DLT
  de la phase 4 ; il n'est **pas** dans le périmètre de cette phase, et la fiche le dit.

**Purge.** `@Scheduled(fixedDelay = 1h, scheduler = "outboxScheduler")`,
`delete from outbox where published_at < now() - :retention` (défaut 7 jours), par lots bornés.
WHY garder 7 jours : une ligne publiée est la seule preuve locale de ce qui est parti, et c'est
ce qu'on regarde quand un consumer prétend n'avoir rien reçu. La purge tourne sur le **même**
thread que le polling : une purge longue retarde donc la publication, d'où les lots bornés.

**Purge de `processed_event` — en périmètre.** `V1__processed_event.sql` promet par écrit que
« la purge des lignes anciennes viendra avec la métrique d'âge de la phase 5 (P5-T5) ». Ne pas
la faire laisserait dans le dépôt un engagement non tenu et la « fuite lente » que
l'anti-objectif §4 interdit à l'outbox. Même mécanique, rétention séparée
(`eda.idempotence.retention`, défaut 30 jours — plus longue que l'outbox, parce qu'elle borne la
fenêtre de déduplication : purger trop tôt, c'est accepter de retraiter un rejeu tardif).
Elle vit dans `notification-service`, qui possède cette table.

**Métriques.** Gauge `eda.outbox.oldest.unpublished.age.seconds`, plus
`eda.outbox.pending` (compte) et `eda.outbox.quarantined`.

- WHY l'**âge** et non le **nombre** comme indicateur : 10 000 lignes qui défilent en une
  seconde vont bien ; une seule ligne bloquée depuis dix minutes est une panne. Le nombre ne
  distingue pas les deux.
- La gauge est servie par l'index partiel `outbox_pending_age_idx` sur `created_at` — un index
  sur `id` ne l'aurait pas servie, et chaque scrape aurait scanné la file entière.
- Elle est évaluée sur le thread de scrape, **hors transaction**. Enregistrement par
  `Gauge.builder(name, this, fn)` en gardant une référence **forte** : la variante qui ne garde
  qu'une référence faible cesse silencieusement de remonter quand l'objet est collecté.
- Honnêteté sur l'objectif 5 : avant la phase 11, personne ne scrape. « On sait dire à tout
  instant » signifie donc « `GET /actuator/metrics/...` le dit », pas « une alerte le dira ».

### 7.7 Dépendances ajoutées

| Module | Dépendance | Pourquoi |
|---|---|---|
| `common-kafka` | `micrometer-core` **`<optional>`** | Les gauges de l'outbox y vivent. `@Transactional`, lui, vient de `spring-tx`, déjà présent via `spring-boot-starter-jdbc` — pas besoin de `starter-data-jpa` ici. |
| `order-service` | `spring-boot-starter-data-jpa`, `spring-boot-starter-flyway`, `flyway-database-postgresql`, `org.postgresql:postgresql` | Redéclarées explicitement. **Pas `flyway-core` seul** (piège CLAUDE.md §5). JPA ici et non `starter-jdbc` : c'est `JpaTransactionManager` qui relie Hibernate et le `JdbcClient` dans une seule transaction (§7.4). |
| `order-service` | Testcontainers `testcontainers-postgresql`, `testcontainers-junit-jupiter` | Le dual-write et `SKIP LOCKED` ne se vérifient pas sans vraie base. |

## 8. Vérification

| Tâche | Comment on vérifie |
|---|---|
| T1 | Test : état committé en base (lu depuis une **autre connexion**), 0 événement publié. Écrit **avant** l'outbox, conservé ensuite comme témoin. |
| T2 | `OutboxSchemaIT` sous `-Pintegration` : la migration passe, `jsonb` refuse un payload non-JSON, la contrainte `(aggregate_id, aggregate_sequence)` refuse un doublon, et les trois index partiels existent. |
| T3 | Test : `JpaTransactionManager` est bien le gestionnaire actif et il n'y a qu'une `DataSource` ; puis un échec après l'insert outbox, avec `flush()` forcé, annule **aussi** l'insert de la commande — vérifié depuis une autre connexion. Les deux tables vides. |
| T4 | `OutboxPublisherIT` : 1 ligne → publiée puis marquée ; broker injoignable → non marquée, `attempts` incrémenté, republiée ensuite ; **séquence 2 sans la 1 → rien n'est publié** ; 50 événements d'un même agrégat → l'ordre des offsets Kafka est **identique** à l'ordre des séquences ; deux publishers concurrents → l'`advisory lock` fait qu'un seul travaille ; échec en milieu de liste → les lignes **déjà publiées ne sont pas republiées** (c'est la correction de la transaction par ligne) ; octets publiés via l'outbox **identiques** à ceux publiés en direct. |
| T5 | Quarantaine : au-delà de `max-attempts`, `quarantined_at` est posé, l'agrégat entier est mis de côté, le compteur bouge. Purge : une ligne publiée de 8 jours est purgée, une de 6 jours non ; idem `processed_event` à 30 jours. Gauge : une ligne non publiée vieille de N secondes → gauge ≈ N, et la requête utilise bien l'index partiel (`explain`). |
| T6 | Fiche + ADR-003 écrits avec les mesures réelles : latence de polling, débit, ordre vérifié, et ce que l'outbox ne sort **pas** du chemin critique. |
| Global | `./mvnw clean verify` → BUILD SUCCESS, 9 modules. Expérience de bout en bout : `POST /orders` avec le broker **arrêté**, puis redémarrage → l'événement part tout seul, et l'ordre des 10 commandes du même client est respecté. |

## 9. Ordre de travail et commits

Un commit par tâche, Conventional Commits, scope = module. Tests avant implémentation.

0. `refactor(common-kafka)` : `EventPublisher` / `KafkaEventPublisher` déménagent d'
   `order-service` vers `common-kafka`. Non prévu au périmètre, mais `OutboxPublisher` ne peut
   pas publier sans, et `common-kafka` ne peut pas dépendre d'un service (§7.5).
1. `feat(order-service)` : T1 — persistance minimale (`OrderEntity`, `V100__orders.sql`) et
   démonstration du dual-write.
2. `feat(common-kafka)` : T2 — `V2__outbox.sql`, et `docs/TASKS.md` acte le remplacement de la
   colonne `headers` par des colonnes explicites.
3. `feat(common-kafka)` : T3 — `OutboxWriter`, séquence par agrégat, une seule transaction.
4. `feat(common-kafka)` : T4 — `OutboxPublisher`, `EventTypeRegistry`, ordre par séquence
   contiguë, transaction par ligne, `advisory lock`, producteur dédié aux horloges courtes.
5. `feat(common-kafka)` : T5 — quarantaine, purges (outbox et `processed_event`), gauges.
6. `feat(order-service)` : branchement, `202` sans partition ni offset, `application.yml`
   commenté propriété par propriété. Amende `PlaceOrderResponse`, les trois tests existants,
   le script P1-T4 et la fiche 01.
7. `feat(infra)` : expérience « broker arrêté pendant la commande ».
8. `docs` : T6 — fiche 05, ADR-003, `docs/TASKS.md`, CLAUDE.md.

## 10. Laissé à l'implémentation

- Intervalle de polling, taille de lot et `max-attempts` exacts, si les défauts rendent
  l'expérience illisible.
- Forme de la purge (un `delete` borné, ou `ctid`-based si la table devient grosse).
- Si `OrderEntity` utilise Lombok ou des accesseurs écrits à la main.
- Nom exact des gauges, à aligner sur les conventions Micrometer de la phase 11.
- Comment la requête de candidats exprime « séquence contiguë » : fonction de fenêtrage,
  `min(sequence)` par agrégat joint au dernier publié, ou lecture applicative. Le comportement
  est fixé par les tests de T4, la requête non.

## 11. Ce que la relecture a changé

Un relecteur a lu la v1 sans accès à la conversation. Treize points, dont trois qui rendaient le
design faux. Les décisions d'arbitrage sont de l'utilisateur (2026-11-28) ; le reste est de moi.

1. **`order by id` n'était pas l'ordre d'écriture.** `bigserial` est attribué à l'`INSERT`, pas
   au `COMMIT` : deux transactions concurrentes (T1 prend 1, T2 prend 2, T2 committe d'abord)
   et un polling qui tombe entre les deux publie 2 puis 1. `SKIP LOCKED` n'y change rien — la
   ligne 1 n'est pas verrouillée, elle est **invisible**. La garantie d'ordre, qui est
   l'objectif 4 et l'anti-objectif 1, ne tenait pas. → `aggregate_sequence` contiguë, décision
   de l'utilisateur.
2. **Une ligne impossible à publier arrêtait toute l'outbox**, sans trace de la cause, et le
   rollback de lot republiait les 99 précédentes à chaque tour — un flot de doublons que rien
   ne bornait. → quarantaine par agrégat (décision de l'utilisateur) **et** transaction par
   ligne (ma décision : l'argument du relecteur sur le débit non borné est juste).
3. **`POST /orders` ne pouvait plus rendre `partition` ni `offset`.** Contrat HTTP cassé, trois
   tests et la fiche 01 à amender — rien de tout cela n'était dans l'ordre de travail. → `202`
   avec `orderId` et `eventId`, décision de l'utilisateur.
4. **La transaction restait ouverte jusqu'à deux minutes** pendant l'envoi Kafka, avec les
   horloges actuelles d'`order-service`. → producteur dédié aux horloges courtes et
   `@Transactional(timeout)`.
5. **`SKIP LOCKED` et l'ordre sont incompatibles entre instances.** → `pg_try_advisory_lock`,
   et le test n'affirme plus que `SKIP LOCKED` préserve l'ordre.
6. **T1 et T3 pouvaient être verts sans rien prouver** : JPA écrit en différé, et un
   `@Transactional` mal placé aurait annulé l'écriture que T1 doit démontrer. → `flush()`
   forcé, lecture depuis une autre connexion, `TransactionTemplate` fermé avant l'envoi.
7. **Le thread du polling dépendait d'un défaut de Boot**, et aurait été partagé avec le
   `retryPauseScheduler` de la phase 4 dès qu'un service importe les deux. →
   `@Scheduled(scheduler = "outboxScheduler")`, vérifié existant par `javap`.
8. **La migration V2 était incomplète** pour la purge et pour la gauge : l'index partiel sur
   `id` ne sert pas `min(created_at)`, et la purge sans index scannait la table chaque heure.
   → trois index partiels, un par requête de la phase.
9. **`EventPublisher` vit dans `order-service`** et `common-kafka` ne peut pas en dépendre. →
   commit de refactor ajouté en étape 0.
10. **Aucun test ne comparait les octets** publiés via l'outbox à ceux publiés en direct, alors
    que CLAUDE.md §5 documente deux pièges Jackson qui frappent exactement là, et que le schéma
    fermé ne les révélerait qu'après le commit. → test d'identité des octets.
11. **La purge de `processed_event` est un engagement écrit** dans `V1__processed_event.sql`
    (« viendra avec P5-T5 »). Elle était hors du design. → en périmètre.
12. **`@Transactional` sur une méthode non publique est silencieusement ignoré**
    (`publicMethodsOnly = true`, vérifié au bytecode). La méthode de polling était en portée
    paquet. → publique, et la raison écrite.
13. **`now()` est l'heure de début de transaction.** → `clock_timestamp()`.

Deux points du relecteur écartés, avec leur raison : il n'y a pas de risque d'interblocage
entre purge et polling (ensembles de lignes disjoints — la purge ne touche que des lignes
publiées, le polling que des non publiées), et `limit` qui rend moins de lignes que demandé en
présence de verrous est sans effet ici puisqu'une seule instance publie.
