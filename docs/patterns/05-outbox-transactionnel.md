# 05 — Écrire en base et publier dans Kafka sans perdre ni inventer d'événement

> Phase 5. Code : `common-kafka/src/main/java/com/formation/eda/kafka/outbox/`,
> `order-service` (`PlaceOrderService`, `DualWriteDemoService`).
> Schéma : `common-kafka/src/main/resources/db/migration/shared/V2__outbox.sql`.
> Décision : [ADR-003](../adr/ADR-003-outbox-polling-vs-cdc.md).
> Design : [docs/superpowers/specs/2026-11-28-phase-5-outbox-transactionnel-design.md](../superpowers/specs/2026-11-28-phase-5-outbox-transactionnel-design.md).

---

## Le problème

`POST /orders` doit faire deux choses : écrire la commande en base, et publier `OrderPlaced`
pour que la saga démarre. Postgres et Kafka sont **deux ressources transactionnelles
distinctes**, et il n'y a pas de transaction commune. Il n'existe donc que deux ordres
possibles, et les deux sont faux.

| Ordre | Ce qui casse |
|---|---|
| état commité, **puis** `send()` | le `send()` échoue → la commande existe en base et **aucun consumer n'en entendra jamais parler**. Perte silencieuse : la réponse HTTP était déjà partie en 202. |
| `send()`, **puis** état commité | la transaction échoue → les consumers réagissent à un fait qui **n'a pas eu lieu**. Paiement autorisé pour une commande qui n'existe pas. |

Ce n'est pas une hypothèse : `DualWriteLossIT` prouve les deux moitiés, et il a fallu trois
précautions pour qu'il prouve quelque chose (cf. [Le piège des tests](#le-piège-des-tests)).

La deuxième ligne est la pire. La première perd de l'information ; la seconde en **invente**.
Et un XA / 2PC entre Postgres et Kafka n'existe pas : Kafka ne participe pas à un commit à deux
phases.

---

## Le mécanisme

La sortie est de n'avoir qu'**une seule ressource** dans la transaction métier. L'événement est
écrit dans une table de la **même base**, dans la **même transaction** que l'état. Un processus
séparé le publie ensuite.

```
POST /orders
  │
  └─ PlaceOrderService        @Transactional  ─────────── UNE transaction Postgres
        ├─ orders         INSERT  (l'état)
        └─ outbox         INSERT  (l'événement, sérialisé en JSON par Jackson)
                                  aggregate_sequence = max(seq de l'agrégat) + 1
     202 Accepted {"outboxSequence": 1}   ← ni partition ni offset : ils n'existent pas encore

────────────────────────────────── frontière ───────────────────────────────────

outbox-1  (un seul thread, toutes les 500 ms)
  │
  └─ OutboxPublisher.publishPending()                      aucune transaction ici
        ├─ pendingCandidates(100)   non publiées, hors agrégats en quarantaine
        ├─ tri par (aggregate_id, aggregate_sequence)
        └─ pour chaque ligne :
             séquence ≠ la suivante attendue → l'agrégat ATTEND
             sinon → TransactionalOutboxRowPublisher.publishOne()   REQUIRES_NEW, timeout 10 s
                        ├─ pg_try_advisory_xact_lock       une seule instance publie
                        ├─ select ... for update skip locked
                        ├─ sérialisation Confluent + send()        ← le Schema Registry entre ICI
                        ├─ update outbox set published_at = clock_timestamp()
                        └─ upsert outbox_progress.last_published_sequence
                     échec → OutboxQuarantine.recordFailure()      REQUIRES_NEW
                                attempts+1, ou quarantaine, et l'agrégat s'arrête
```

Quatre décisions portent tout le reste.

### 1. La sérialisation est coupée en deux

JSON à l'**écriture**, format Confluent à la **publication**. Ce n'est pas un détail
d'implémentation, c'est le point du pattern : sérialiser au format Confluent exigerait un appel
au Schema Registry, donc remettrait une **dépendance distante dans la transaction métier** —
exactement ce que l'outbox existe pour en sortir. Le JSON, lui, ne dépend que de Jackson.

### 2. L'ordre est porté par `aggregate_sequence`, pas par `id`

Un `bigserial` est attribué à l'`INSERT`, **pas au `COMMIT`**. Deux transactions concurrentes :
T1 prend 1, T2 prend 2, T2 commite d'abord. Un polling qui tombe entre les deux commits ne voit
que la 2, la publie, puis publie la 1 **après**. `FOR UPDATE SKIP LOCKED` n'y change rien : la
ligne 1 n'est pas verrouillée, elle est **invisible**.

La séquence, elle, est attribuée *dans* la transaction métier, et la contrainte
`unique (aggregate_id, aggregate_sequence)` arbitre entre deux transactions concurrentes sur le
même agrégat : l'une passe, l'autre rejoue.

### 3. Une ligne n'est publiée que si sa séquence est la **suivante attendue**

S'il manque la 2, les 3, 4 et 5 attendent — même visibles, même publiables. C'est l'inverse du
choix de la phase 4 : un consumer ne doit **pas** bloquer sa partition, un publisher **doit**
bloquer son agrégat. Parce que personne n'attend derrière lui, et parce que l'ordre des offsets
Kafka ne se corrige pas après coup.

### 4. Une transaction par **ligne**, jamais par lot

Une transaction de lot annulerait les lignes déjà publiées quand la n-ième échoue. Une ligne
empoisonnée en position 100 ferait republier les 99 précédentes **à chaque tour de polling**,
indéfiniment. La phase 4 déduplique l'effet métier, pas le débit : le topic, la rétention et le
lag des consumers encaisseraient un flot que rien n'arrêterait.

---

## Le piège central

> **Deux `@Scheduled` parfaitement écrits ne tournent pas sans `@EnableScheduling`, et Spring ne
> dit pas un mot.**

Trouvé le 2026-12-19, en vérifiant cette fiche sur l'infra réelle — soit **quatre tâches après**
l'écriture du publisher. Le symptôme, vu de l'extérieur, est indiscernable du bon
fonctionnement :

```
POST /orders                                   → 202 Accepted, outboxSequence: 1
select * from outbox                           → la ligne est là, attempts = 0
/actuator/metrics/eda.outbox.pending           → 1.0
/actuator/metrics/...oldest.unpublished.age    → 612.39      ← et ça monte
kafka-console-consumer                         → rien
```

Aucune erreur, aucun `WARN`, aucune tentative. `attempts` reste à 0 — ce qui est *exactement* ce
qu'on observe aussi quand le publisher attend une séquence manquante. La métrique d'âge, elle,
dit la vérité : une file qui monte sans que `attempts` bouge, c'est soit un trou de séquence,
soit **personne au volant**.

Pourquoi aucun test ne l'a vu : `OutboxPublisherIT` appelle `publishPending()` **directement**,
comme il doit le faire pour tester la logique de contiguïté sans horloge. Aucun test
n'affirmait que quelque chose *appelle* cette méthode. C'est la même famille de pannes muettes
que `flyway-core` sans son auto-configuration (phase 4) ou `@Transactional` sur une méthode non
publique : **le code est juste, le câblage manque, et rien ne le signale**.

Le garde-fou ajouté est un test de câblage, pas un chronomètre :

```java
Map<String, ScheduledTaskHolder> holders = context.getBeansOfType(ScheduledTaskHolder.class);
assertThat(holders).isNotEmpty();              // sans @EnableScheduling : vide
assertThat(scheduled)
        .anyMatch(task -> task.contains("OutboxPollingTrigger.poll"))
        .anyMatch(task -> task.contains("OutboxPurgeTrigger.purge"));
```

**Et sa correction a elle-même un effet de bord**, trouvé dans la foulée : un `fixedDelay`
s'exécute une première fois **immédiatement** au démarrage du contexte. Une fois
`@EnableScheduling` posé, `./mvnw test` a publié dans le vrai broker une ligne en attente de la
base de développement — qu'aucun test n'avait écrite. D'où `eda.outbox.initial-delay`, mis à
`1h` par ce test : la tâche reste **enregistrée**, donc vérifiable, mais ne part pas.

---

## Mesure 1 — la latence, c'est la moitié de l'intervalle de polling

Cinq commandes, `eda.outbox.poll-interval = 500ms`, latence = `published_at - created_at` :

```
 id | latence_s
----+-----------
  6 |     0.230
  7 |     0.330
  8 |     0.110
  9 |     0.385
 10 |     0.155
```

Moyenne **242 ms**, soit la moitié de l'intervalle, comme prévu : un événement arrive en moyenne
au milieu de la fenêtre d'attente. C'est le prix du polling, et l'argument central de
l'[ADR-003](../adr/ADR-003-outbox-polling-vs-cdc.md).

À titre de comparaison, la même ligne pendant que l'ordonnanceur était mort : **228 s**, et elle
serait restée là indéfiniment.

---

## Mesure 2 — un trou de séquence arrête l'agrégat, et la métrique le dit

Ligne insérée à la main avec `aggregate_sequence = 2` pour un agrégat neuf (donc la 1 manque) :

```
 id | aggregate_sequence | attempts | published_at
----+--------------------+----------+--------------
 11 |                  2 |        0 |

eda.outbox.pending                        = 1.0
eda.outbox.oldest.unpublished.age.seconds = 4.83   → 13.45 → ...
eda.outbox.quarantined                    = 0.0
```

`attempts = 0` : le publisher **attend**, il ne compte pas un échec. Rien n'est cassé, rien ne
part.

Puis la séquence 1 est insérée :

```
 id | aggregate_sequence |         published_at          | latence_s
----+--------------------+-------------------------------+-----------
 12 |                  1 | 2026-12-19 12:16:55.738071+00 |     0.203
 11 |                  2 | 2026-12-19 12:16:55.778178+00 |    18.422
```

Les deux partent dans le **même tour**, dans l'ordre des séquences — 40 ms d'écart. Et côté
Kafka :

```
Partition:1  Offset:6715  order-GAP-DEMO  {... "occurredAt":"2026-12-19T12:16:55.535018Z" ...}
Partition:1  Offset:6716  order-GAP-DEMO  {... "occurredAt":"2026-12-19T12:16:37.355811Z" ...}
```

**L'ordre des offsets suit la séquence, pas l'horodatage.** L'événement de l'offset 6716 a eu
lieu 18 s *avant* celui de l'offset 6715. C'est voulu : la séquence est l'ordre décidé par
l'écrivain, `occurredAt` n'est qu'une donnée. Un consumer qui trierait par `occurredAt`
retrouverait le désordre que tout ce mécanisme évite.

---

## Mesure 3 — la quarantaine, et ce qu'elle coûte

Deux lignes sur un même agrégat : séquence 1 avec un `event_type` inconnu du déploiement,
séquence 2 parfaitement valide.

```
 id | seq |      event_type      | attempts | quarantaine | publiee | erreur
----+-----+----------------------+----------+-------------+---------+--------------------------
 13 |   1 | OrderPlacedV9Inconnu |        1 | t           | f       | UnknownEventTypeException
 14 |   2 | OrderPlaced          |        0 | f           | f       |

eda.outbox.quarantined = 1.0
eda.outbox.pending     = 1.0        ← la ligne 14, arrêtée alors qu'elle est publiable
```

```
ERROR ... OutboxQuarantine : ligne 13 en quarantaine immediate, agregat order-QUAR-DEMO arrete
WARN  ... OutboxPublisher  : agregat order-QUAR-DEMO arrete sur la sequence 1
```

Deux choses à lire ici.

**Quarantaine immédiate, pas après 10 tentatives.** Réessayer un type inconnu n'a aucun sens :
le déploiement courant ne saura pas davantage le construire dans 500 ms. Attendre `maxAttempts`
ne retarderait que le signalement. Les échecs *transitoires* (broker injoignable, timeout), eux,
comptent jusqu'à `maxAttempts = 10`.

**L'agrégat entier est arrêté.** La ligne 14 est valide et ne part pas, parce que la publier
casserait l'ordre de son agrégat. C'est le prix assumé de la garantie d'ordre : un agrégat en
quarantaine est un agrégat **arrêté**, et c'est pourquoi `eda.outbox.quarantined` est une
métrique et pas un compteur de log.

Sortie de quarantaine — opération **humaine**, corriger la cause puis remettre les compteurs :

```sql
update outbox set event_type = 'OrderPlaced', payload = '...',
                  quarantined_at = null, attempts = 0, last_error = null
 where id = 13;
```

```
 id | seq |         published_at          | quarantined_at
----+-----+-------------------------------+----------------
 13 |   1 | 2026-12-19 12:18:08.712179+00 |
 14 |   2 | 2026-12-19 12:18:08.770624+00 |

eda.outbox.quarantined = 0.0
```

Les deux repartent dans l'ordre, au tour suivant. Un endpoint de reprise serait l'équivalent du
rejeu DLT de la phase 4 ; il n'est pas au périmètre de cette phase.

---

## Le code clé

### L'écriture — aucune transaction, et c'est tout l'intérêt

```java
public class OutboxWriter {
    public long write(String topic, DomainEvent event) {
        String aggregateId = event.envelope().aggregateId();
        long sequence = repository.nextSequenceFor(aggregateId);
        repository.insert(new OutboxRecord(..., sequence, ...,
                objectMapper.writeValueAsString(event), 0));
        return sequence;
    }
}
```

Ce writer ne commite rien, ne crée rien, ne retente rien. Il **ajoute une ligne à la transaction
que le cas d'usage a déjà ouverte**. Les deux écritures tombent ou tiennent ensemble parce
qu'elles sont la même transaction Postgres.

Ce qui rend cela possible n'est pas l'ORM : c'est que `JpaTransactionManager` lie la connexion
JDBC sous la clé de la `DataSource`, donc le `JdbcClient` de l'outbox rejoint la transaction
d'Hibernate. Avec un `JdbcTransactionManager` seul — ce que donne `starter-jdbc` sans JPA —
Hibernate ne rejoindrait pas, et il y aurait **deux** transactions. C'est l'hypothèse dont
dépend toute la phase, et elle a son test.

### La publication — deux beans, et pas deux méthodes

```java
@Transactional(propagation = Propagation.REQUIRES_NEW, timeout = 10)
public void publishOne(OutboxRecord candidate) {
    if (!repository.tryAcquirePublisherLock()) throw new PublisherBusyException();
    Optional<OutboxRecord> locked = repository.lockForPublication(candidate.id());
    ...
    eventPublisher.publish(row.topic(), event);
    repository.markPublished(row.id(), row.aggregateId(), row.aggregateSequence());
}
```

Si `OutboxPublisher` appelait son propre `publishOne()`, l'auto-invocation **contournerait le
proxy Spring** et la transaction par ligne n'existerait pas — sans aucun signal. Le découpage en
deux beans rend l'appel inter-proxy obligatoire. Même raison pour la méthode `public` : Spring
ignore `@Transactional` en silence sur une méthode non publique.

### Les requêtes qui portent les garanties

```sql
-- la file : un agrégat qui a UNE ligne en quarantaine est exclu EN ENTIER
where o.published_at is null and o.quarantined_at is null
  and not exists (select 1 from outbox q
                   where q.aggregate_id = o.aggregate_id and q.quarantined_at is not null)
order by o.aggregate_id, o.aggregate_sequence

-- verrou TRANSACTIONNEL : relâché au commit comme au rollback
select pg_try_advisory_xact_lock(?)

-- l'instant de publication, pas celui de l'ouverture de la transaction
update outbox set published_at = clock_timestamp() where id = ?
```

`pg_advisory_lock` **de session** survivrait au retour de la connexion dans le pool Hikari : un
publisher qui lève laisserait l'outbox bloquée définitivement. Et `SKIP LOCKED` seul empêche le
doublon mais **pas le désordre** — l'instance B sauterait les lignes verrouillées par A et
publierait des séquences postérieures avant elles.

### La borne de contiguïté est une table, pas une requête

`outbox_progress` existe parce que la réponse évidente ne tient pas : `max(aggregate_sequence)
where published_at is not null` est **effacé par la purge**. Après la première purge, le
publisher attendrait une séquence qu'il ne verrait plus jamais, et l'agrégat se bloquerait en
silence. Une ligne par agrégat, mise à jour dans la même transaction que le marquage, jamais
purgée.

---

## Le piège des tests

`DualWriteLossIT` a d'abord été **vert par accident**, et trois précautions ont été nécessaires :

1. un `TransactionTemplate` **fermé** avant l'envoi, et non un `@Transactional` autour des deux —
   sinon l'exception du publisher annulerait l'écriture, et le test démontrerait l'**inverse** de
   ce qu'il prétend ;
2. la vérification lue depuis une **autre connexion** : celle de la transaction montrerait l'état
   d'une transaction peut-être jamais commitée ;
3. un `@BeforeEach` qui remet le double de publisher à zéro. Il manquait : le double étant un bean
   partagé, le second test désactivait l'échec attendu par le premier.

`SingleTransactionIT` a eu le même genre de maladie : sa première version écrivait dans l'outbox
via une **autre `DataSource`**, donc testait deux transactions en croyant en tester une. Il a
détecté sur lui-même le défaut exact qu'il existe pour détecter. Il force aussi un `flush()`
avant l'échec — sans lui, l'`INSERT orders` resterait dans le contexte de persistance et le
test ne distinguerait pas un rollback réussi d'une écriture jamais partie.

---

## Comment le casser, pour voir l'échec

| Ce qu'on casse | Comment | Ce qu'on voit |
|---|---|---|
| l'ordonnanceur | retirer `@EnableScheduling` d'`OrderServiceApplication` | 202, ligne écrite, `attempts = 0`, âge qui monte, **rien dans le topic**, aucun log |
| l'ordre | trier la file `order by id` au lieu de `(aggregate_id, aggregate_sequence)` | sous écritures concurrentes, des offsets Kafka dans le désordre d'un même agrégat |
| la contiguïté | insérer une séquence 2 sans la 1 | l'agrégat s'arrête, `pending` ≥ 1, `attempts` reste à **0** |
| l'atomicité | déplacer le `send()` **dans** `PlaceOrderService` | retour au dual-write : `DualWriteLossIT` repasse au rouge |
| la transaction par ligne | appeler `publishOne()` depuis `OutboxPublisher` (auto-invocation) | plus de transaction par ligne, et **aucun signal** : les lignes se publient sans verrou |
| le verrou | remplacer `pg_try_advisory_xact_lock` par `pg_advisory_lock` | un publisher qui lève laisse l'outbox bloquée jusqu'au redémarrage |
| la borne | remplacer `outbox_progress` par `max(seq) where published_at is not null` | tout marche — jusqu'à la première purge, puis l'agrégat se bloque en silence |
| la quarantaine | mettre `maxAttempts` très haut et casser un payload | une ligne impossible reboucle toutes les 500 ms, et son agrégat n'avance plus |

---

## Comment vérifier

```powershell
$env:JAVA_HOME = "C:\Users\mouha\Documents\WorkspaceJAVA\1-MesJDKs\MicrosoftOpenJDKs\jdk-25.0.2+10"
```

```powershell
./mvnw clean verify -Pintegration
```

```powershell
docker compose -f infra/docker-compose.yml up -d --wait
```

```powershell
./mvnw install -DskipTests
```

```powershell
./mvnw -pl order-service spring-boot:run -Dspring-boot.run.profiles=lab
```

```powershell
curl.exe -s -X POST http://localhost:8091/orders -H "Content-Type: application/json" -d '{\"customerId\":\"cust-1\",\"currency\":\"EUR\",\"lines\":[{\"sku\":\"SKU-1\",\"quantity\":1,\"unitPrice\":10.00}]}'
```

```powershell
docker exec postgres psql -U eda -d orders -c "select id, aggregate_sequence, published_at, attempts from outbox order by id;"
```

```powershell
curl.exe -s http://localhost:8091/actuator/metrics/eda.outbox.oldest.unpublished.age.seconds
```

La vérification qui compte n'est pas « le test passe » mais **« la ligne a `published_at`, et le
topic la contient »**. C'est précisément celle qui manquait pendant quatre tâches.

---

## Ce que cette phase ne couvre pas

- **La purge de `processed_event`** vit dans `notification-service`, pas ici : ce qui est
  spécifique au service n'est pas le SQL mais son **ordonnancement**. En phase 6, quatre services
  de plus auront ce registre.
- **Le rejeu d'une ligne en quarantaine** reste manuel (SQL). L'équivalent du
  `POST /admin/dlt/replay` de la phase 4 n'est pas écrit.
- **Plusieurs instances** d'`order-service` fonctionnent (verrou consultatif + `SKIP LOCKED`),
  mais une seule publie à la fois : le débit ne monte pas avec les instances. Volontaire — l'ordre
  prime, et la phase 7 reviendra sur le sujet avec les transactions Kafka.
- **L'outbox ne rend pas la publication exactement-une-fois.** Un `send()` réussi dont l'accusé
  se perd republie au tour suivant. C'est l'idempotence consumer de la phase 4 qui absorbe le
  doublon, pas l'outbox.
- **`occurredAt` ne sert pas à ordonner.** La phase 8 remplacera cet état jetable par l'histoire
  de l'agrégat, et `aggregate_sequence` deviendra son numéro de version.
