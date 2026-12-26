# 08 — L'état est une conclusion, pas un fait : event sourcing et CQRS

> Phase 8. Code : `order-service` uniquement.
> Écriture : `domain/Order.java` (le repli), `domain/OrderEventStore.java`,
> `infrastructure/persistence/JdbcOrderEventStore.java`, migration `V103__order_events.sql`.
> Lecture : `domain/OrderSummary.java`, `JdbcOrderSummaryStore.java`,
> `application/OrderProjector.java`, `api/OrderQueryController.java`, `V104__order_summary.sql`.
> Coût : `domain/AggregateFingerprint.java`, `JdbcOrderSnapshotStore.java`,
> `V105__order_snapshot.sql`.
> Évolution : `domain/OrderEventUpcaster.java`, `OrderPlacedV1ToV2Upcaster.java`,
> `JacksonOrderEventDecoder.java`.
> À lire après [05 — outbox transactionnel](05-outbox-transactionnel.md) : l'outbox publie ce que la
> base décide, l'event sourcing change **ce que la base garde**.

---

## Le problème

Une table `orders` avec une colonne `status` répond à une question : *dans quel état est cette
commande ?* Elle en détruit une autre, à chaque `update` : *comment y est-elle arrivée ?*

Ce n'est pas un manque de confort. C'est une perte d'**information**, et elle est définitive. Une
commande `CANCELLED` ne dit pas si elle a été annulée avant ou après le paiement, ni combien de fois
le stock a été tenté. Les questions qu'on ne s'est pas posées au moment de concevoir la table sont
celles auxquelles on ne pourra jamais répondre — et ce sont précisément celles que le métier pose
six mois plus tard.

L'event sourcing renverse la charge : **les faits sont la vérité, l'état en est un résumé**. `status`
n'est plus une donnée, c'est le résultat d'un calcul sur `order_events`. On ne peut plus perdre ce
qu'on n'a pas enregistré, parce qu'on enregistre ce qui s'est produit et non ce qu'on en a conclu.

Le prix est immédiat et il faut le nommer : **répondre à `GET /orders/{id}` demande maintenant de
replier toute une histoire**. CQRS est la réponse à ce prix, pas une élégance d'architecture — le
côté lecture devient une projection, entretenue à part, dont le seul rôle est de répondre vite à la
question qu'on pose le plus souvent.

---

## Le mécanisme

### L'event store : la clé primaire est l'arbitre

```sql
create table order_events (
    aggregate_id text   not null,
    sequence     bigint not null,
    event_type   text   not null,
    event_id     uuid   not null,
    occurred_at  timestamptz not null,
    recorded_at  timestamptz not null default now(),
    payload      jsonb  not null,
    primary key (aggregate_id, sequence)
);
```

Trois décisions tiennent dans ces huit lignes.

**Pas de `bigserial` global.** Le réflexe est d'ajouter un numéro d'ordre global pour pouvoir rejouer
« tout depuis l'offset N ». Il ne marche pas : une séquence est attribuée à l'**INSERT**, pas au
**COMMIT**. Deux transactions concurrentes prennent 41 et 42, la seconde commite d'abord, un lecteur
qui avance son curseur à 42 **saute définitivement 41** — qui apparaîtra une milliseconde plus tard.
Le défaut est invisible en séquentiel et ne se manifeste que sous charge.

**Un seul index unique, et c'est la clé primaire.** C'est elle que nomme le `on conflict`. Une
seconde contrainte unique — sur `event_id`, par exemple, qui paraît naturelle — ferait **lever**
l'instruction sous concurrence au lieu de ne rien faire : la perdante bute sur l'index non arbitré.
Le piège a déjà été payé en phase 6 sur la table `shipment`, et `OrderEventStoreIT` le tient en
comptant les index UNIQUE de la table et en écrivant à 8 threads.

**`recorded_at` n'est pas un curseur.** Il vaut `now()`, c'est-à-dire l'heure de **début de
transaction** : deux événements commités dans l'ordre peuvent porter des `recorded_at` dans l'ordre
inverse. Il sert au diagnostic, jamais à décider ce qui a déjà été lu.

### Le repli : exhaustif par refus

```java
public static Optional<Order> rebuild(List<OrderEventRecord> history, OrderEventDecoder decoder) {
    Order order = null;
    long expected = 1;
    for (OrderEventRecord record : history) {
        if (record.sequence() != expected) {
            throw new CorruptedHistoryException("histoire de %s discontinue : …");
        }
        expected++;
        DomainEvent event = decoder.decode(record);
        order = order == null ? create(record, event) : order.apply(record, event);
    }
    return Optional.of(order);
}
```

Quatre refus, et ce sont eux le mécanisme — pas le `for`. L'histoire doit commencer **à la séquence
1 par un `OrderPlaced`** ; les séquences doivent être **contiguës** ; aucun événement ne suit un état
terminal ; un type inconnu **lève**.

La raison est toujours la même, et c'est le fil de toute la phase : un repli permissif ne lève
jamais, et c'est exactement le problème. Un événement sauté produit un état parfaitement
**cohérent** — une commande annulée affichée « en attente de paiement » — et rien ne le signale. Un
`default -> this` dans le `switch` serait le piège central du pattern : un déploiement ancien
relisant une histoire écrite par un plus récent afficherait des commandes livrées comme étant en
attente, sans une erreur et sans un log.

### La concurrence optimiste : la séquence attendue

Écrire en séquence `n+1` après avoir lu la version `n` **est** le contrôle de concurrence : deux
écrivains partis de la même lecture visent la même séquence, et la clé primaire en refuse un.

```java
long last = lastSequence(event.aggregateId());
if (event.sequence() > last + 1) {
    throw new IllegalArgumentException("écrire en séquence %d laisserait un trou…");
}
if (append(event)) return AppendOutcome.APPENDED;
UUID stored = storedEventId(event.aggregateId(), event.sequence());
if (event.eventId().equals(stored)) return AppendOutcome.DUPLICATE;
throw new OptimisticConcurrencyException(event.aggregateId(), event.sequence());
```

La distinction entre les trois issues est ce qui rend le mécanisme utilisable. `DUPLICATE` est le cas
**normal** d'un rejeu : le même `event_id` à la même séquence, donc rien à faire. Un `event_id`
**différent** à la même séquence est un vrai conflit, et il est **transitoire** — l'appelant relit et
retente. Les confondre ferait soit traverser les étages de retry pour un rejeu ordinaire, soit
abandonner silencieusement une écriture légitime.

**Et `on conflict do nothing` *attend* une insertion concurrente non commitée, il ne la saute pas.**
Le réflexe inverse est naturel — « do nothing, donc il ne fait rien » — et il a été écrit noir sur
blanc dans un commentaire avant d'être démenti par la mesure : le test construit pour l'éprouver
s'est **bloqué**, `EXIT=124` après 420 s, sans un mot d'erreur. Postgres attend de savoir si le
conflit est réel. Conséquence utile : relire la ligne après un `do nothing` infructueux est **fiable
par construction**, puisque quand on y arrive, plus aucune écriture concurrente sur cette clé n'est
en vol.

### La projection : une garde monotone, et pas de curseur

```sql
insert into order_summary (…) values (…)
on conflict (order_id) do update
   set …, version = excluded.version, updated_at = now()
 where order_summary.version < excluded.version
```

La garde `version <` est ce qui rend la projection idempotente et **insensible à l'ordre** : une
projection plus ancienne arrivant après une plus récente ne fait rien. Sans elle, deux projecteurs
concurrents feraient reculer le modèle de lecture.

Il n'y a **pas de curseur global** dans cette table, et pour la raison déjà donnée : `recorded_at`
vaut l'heure de début de transaction, donc aucun « depuis la dernière fois » n'est sûr. La projection
est reconstruite **par agrégat**, à partir de son histoire entière.

Noter l'asymétrie avec le côté écriture : une projection ne doit **jamais** refuser ce que la source
de vérité a accepté. Elle n'est pas un lieu de validation — c'est l'inverse exact du raisonnement de
la phase 6 sur la table `payment`, où la contrainte de forme est précisément ce qui protège.

### La lecture : la séparation est dans le câblage

`OrderQueryController` ne dépend que de `OrderSummaryStore`. Un test lit le **bytecode** du
contrôleur et vérifie que son pool de constantes ne contient pas les noms internes d'`OrderEventStore`,
`OrderEventRecord`, `OrderEventDecoder`, `EventSourcedOrders` ni `OrderProjector`. La limite est
écrite dans le test lui-même : cela prouve que le contrôleur ne **nomme** pas le côté écriture, pas
que rien de ce qu'il appelle ne lise l'event store.

Le 404 de cet endpoint est **ambigu par conception** : « cette commande n'existe pas » et « la
lecture n'a pas encore rattrapé l'écriture » sont indiscernables côté lecture. C'est la cohérence
éventuelle, dite au client plutôt que cachée — et, bénéfice imprévu, c'est ce qui permettra à
l'autorisation de la phase 12 de rendre le **même** 404 pour la commande d'autrui sans changer un mot
du contrat.

### La reconstruction : pourquoi purger, alors que reprojeter semble suffire

**La garde monotone est exactement ce qui rend une réparation sur place impossible.** Une ligne
**fausse à la bonne version** n'est jamais réécrite : reprojeter ne la corrige pas, et ne signale
rien. C'est le cas d'un bug de projecteur corrigé depuis, ou d'une colonne ajoutée après coup. La
purge n'est donc pas de la paresse, c'est le seul moyen de réparer ce que la garde protège. Bénéfice
secondaire gratuit : une projection **orpheline**, dont plus aucun événement ne rend compte, disparaît
sans qu'aucun `delete` ciblé n'ait à être écrit.

Purge et rejeu tiennent dans **une seule transaction** : les lecteurs voient l'ancienne projection
jusqu'au commit, donc aucune fenêtre de 404. Le revers est réel et assumé — transaction longue,
verrous sur toutes les lignes, tout-ou-rien.

Deux garde-fous, pour la même raison inversée. L'opération est **refusée** au-delà de 10 000 agrégats,
car une reconstruction bornée qui purge puis s'arrête détruirait des projections qu'elle ne sait pas
restaurer : le garde-fou deviendrait un mécanisme de perte de données. Et elle est refusée quand
l'event store est **vide** alors que la projection ne l'est pas — en l'état, le seul chemin de perte
de données du service, qui se présentait comme un succès (`aggregates: 0`).

### Les photographies : un cache, et l'empreinte qui le périme toute seule

Une photo fige la **forme** de l'agrégat, pas seulement ses valeurs. Ajouter un champ à `Order` rend
toutes les photos antérieures silencieusement fausses : le champ arrive à `null`, et les événements
qui l'auraient renseigné sont *précisément* ceux que la photo fait sauter. **Une photo périmée est
pire que pas de photo** — sans cache, le repli intégral donne la bonne réponse.

La forme évidente serait `static final int SNAPSHOT_VERSION = 1` avec un commentaire « à incrémenter
quand `Order` change ». C'est le piège `LISTENED_STAGES` de la phase 7, mot pour mot : une constante
accompagnée d'un commentaire « doit rester égale à » est un invariant **non vérifié** qui se présente
comme une vérification. L'empreinte est donc **dérivée de la source de vérité** — les composants du
record, par réflexion, en descendant dans les arguments génériques, les records imbriqués et les
constantes d'enum. Ajouter un champ la change tout seul.

Trois dégradations mènent au repli intégral plutôt qu'à une panne : forme périmée, photo **en avance**
sur l'histoire (l'event store purgé sous elle), photo illisible. Un cache n'a pas le droit de faire
échouer une lecture qu'il suffisait de ne pas utiliser.

### L'upcasting : au chargement, jamais par migration

Le réflexe est d'écrire `update order_events set payload = …`. C'est ce qu'un event store
**interdit** : un événement est un fait passé, et réécrire un fait détruit la seule propriété pour
laquelle on paie cette table. Trois raisons concrètes au-delà du principe :

- le même payload est déjà parti sur un topic, où il restera pendant toute la rétention : la base et
  le topic divergeraient ;
- une migration doit s'exécuter **une seule fois**, et rien ne garantit qu'elle n'a pas déjà tourné à
  moitié ; un upcaster est idempotent par construction, puisqu'il est choisi d'après la version
  **portée par le payload** ;
- une migration ratée est irréversible ; un upcaster faux se corrige en redéployant.

**La répartition de la rigueur est le point structurant.** `OrderPlaced` **tolère** un `channel`
null ; le domaine le **refuse**. Ce n'est pas une incohérence : ce record est désérialisé depuis
**deux** sources, et les topics portent des `OrderPlaced` v1 que **quatre** consumers relisent avec
cette classe. Exiger le champ dans le record les casserait *sans qu'une ligne de leur code ne
change* — le piège de P6-T5. `Order.create` refuse donc `null` avec « un upcaster manque pour la
version N », de sorte qu'un upcaster oublié est **bruyant**.

Même logique sur le fil : `channel` est hors du tableau `required` du schéma. Le registre l'a
confirmé — `is_compatible: true` en **BACKWARD** — et l'avoir rendu obligatoire aurait fait échouer
l'enregistrement, un lecteur du nouveau schéma devant pouvoir relire tout le passé. **Le contrat de
transport et le contrat du domaine n'ont pas à être les mêmes, et l'upcasting est l'adaptateur entre
les deux.**

---

## La cohérence à terme, et le lag qu'elle crée

La séparation écriture/lecture a une conséquence qu'on ne peut pas configurer pour la faire
disparaître : **entre l'instant où un fait est écrit et celui où la lecture le reflète, il y a un
délai**. Ce n'est pas un défaut d'implémentation, c'est la définition du pattern.

Le test qui le dit le mieux ne vérifie rien de positif : `untilTheProjectorRunsTheReadSideSeesNothing`.
L'écriture est faite, l'histoire est complète, et la lecture l'ignore encore. Un test qui *échoue*
quand le système devient cohérent trop vite serait absurde ; celui-ci échouerait si la lecture
devenait synchrone, c'est-à-dire si quelqu'un « corrigeait » la cohérence à terme en appelant le
projecteur depuis le contrôleur — ce qui détruirait la séparation en gardant le vocabulaire.

**Ce que le lag mesure, et la raison pour laquelle `updated_at` est délicat.** La colonne n'est posée
que dans le `do update` et par le `default` à l'insertion, jamais par une écriture **ignorée** par la
garde monotone. L'inverse paraît plus simple — toucher `updated_at` à chaque passage du projecteur —
et il est faux dans un seul sens, le pire : le lag se mesurerait sur un événement **jamais appliqué**,
donc il serait **toujours optimiste**. Un indicateur de retard qui se trompe en annonçant moins de
retard qu'il n'y en a est pire qu'absent, puisqu'il sert à décider qu'il n'y a rien à faire.

Trois grandeurs se ressemblent et ne disent pas la même chose :

| Grandeur | Ce qu'elle mesure | Ce qu'elle ne mesure pas |
|---|---|---|
| `occurred_at` → `updated_at` | le retard **métier** de bout en bout | rien du découpage interne |
| `recorded_at` → `updated_at` | le retard du **projecteur** seul | l'attente avant l'écriture |
| `version` de l'histoire vs `version` de la ligne | le retard en **événements**, pas en temps | une projection figée depuis une heure sur un agrégat sans activité |

La dernière est la seule qui distingue « en retard » de « à jour sur un agrégat inactif ». Les deux
premières confondent les deux, et c'est ce qui rend un tableau de bord de lag trompeur sur un domaine
à trafic irrégulier — une commande créée la nuit affiche un retard énorme qui n'est que son âge.

**`updated_at` n'est pas exposé au client**, et c'est délibéré : la requête de lecture ne la
sélectionne pas. Un retard de projection est une donnée d'exploitation ; un client qui le recevrait
n'en pourrait rien faire, sinon en tirer des conclusions fausses sur sa propre commande.

**Ce qui n'est pas fait ici** : aucune jauge n'expose ce lag. La colonne qui permet de le calculer
existe et sa sémantique est tenue par un test dans les deux sens, mais l'instrumentation reste à
écrire — et le piège de la jauge à `WeakReference` déjà payé dans ce dépôt vaut d'être relu avant.

---

## Le fil qui relie les huit tâches

Chaque mécanisme de cette phase protège contre **un état plausible et faux**, jamais contre un crash.

C'est ce qui les rend tous contre-intuitifs de la même façon. Un crash est bruyant : la pile
s'affiche, la transaction est annulée, quelqu'un vient s'en plaindre. Un état plausible et faux
traverse les tests, s'affiche dans l'interface, est recopié dans des rapports — et n'est découvert
que par un client qui ne reconnaît pas sa commande.

| Mécanisme | L'état faux qu'il empêche |
|---|---|
| Contiguïté des séquences | un événement sauté, donc un état cohérent et faux |
| `switch` exhaustif par refus | un type inconnu ignoré par un déploiement ancien |
| Trois issues distinctes à l'append | un rejeu pris pour un conflit, ou l'inverse |
| Garde monotone de la projection | un modèle de lecture qui recule |
| Purge avant rejeu | une ligne fausse **à la bonne version**, que rien ne réécrit |
| Empreinte de forme dérivée | une photo qui sert des champs amputés |
| Refus du `channel` null dans le domaine | un upcaster oublié, qui ne se verrait nulle part |

---

## Comment le casser, pour voir l'échec

**1. Remplacer le refus de discontinuité par un `continue`.** Supprimer à la main l'événement de
séquence 2 d'une commande qui en a trois, puis relire : l'agrégat remonte un état complet et faux,
sans une erreur. C'est la démonstration la plus directe que le refus **est** le mécanisme.

**2. Mettre `default -> this` dans le `switch` d'`apply`.** Ajouter une ligne d'un type inconnu dans
`order_events`, relire : la commande s'affiche dans son état d'avant, indéfiniment.

**3. Fabriquer une photo périmée.** Écrire dans `order_snapshot` un état faux au bon numéro de
version avec une empreinte quelconque, puis lire : la photo est ignorée et le repli intégral prend la
main. Retirer le filtre `isUsable()` pour voir l'état menteur être servi.

**4. Corrompre une ligne de projection à la bonne version**, puis la reprojeter : `save()` rend
`false` et **rien ne change**. Seule la reconstruction la répare. C'est la justification de la purge,
montrée plutôt qu'affirmée.

**5. Retirer l'upcaster** de `JacksonOrderEventDecoder` et relire un payload v1 : la désérialisation
réussit avec `channel = null`, et c'est le **domaine** qui refuse, en nommant la version qui manque.

**6. Oublier de mettre à jour l'enveloppe dans un upcaster** : sans la borne `MAX_UPCAST_STEPS`, le
décodeur boucle à l'infini — et une boucle infinie dans un décodeur bloque la partition du consumer
qui l'appelle.

**7. Ouvrir une transaction qui insère en séquence `n` sans jamais la commiter**, puis tenter la même
séquence depuis une autre connexion : le second écrivain **attend**. `commit()` → `DUPLICATE`,
`rollback()` → `APPENDED`. C'est le seul moyen déterministe d'atteindre cette branche : un test à N
threads ne l'atteint **jamais** (mesuré : `{DUPLICATE=7, APPENDED=1}`, trois fois sur trois).

---

## Les pièges payés, et ce qui les rend invisibles

Tous sont consignés dans `CLAUDE.md` §5.

| Piège | Pourquoi il ne se voit pas |
|---|---|
| `on conflict do nothing` **attend** une insertion non commitée | le test se **bloque** sans un mot (`EXIT=124`), on soupçonne le réseau |
| Un `bigserial` global saute des lignes | attribué à l'INSERT, pas au COMMIT : invisible en séquentiel |
| Une seconde contrainte unique casse le `do nothing` | ne lève que sous concurrence, et la contrainte ne faisait que **redire** la clé primaire |
| `containsAll` d'un ensemble **vide** est vrai | « entièrement servie » dès le premier événement |
| La garde monotone empêche la réparation sur place | reprojeter rend `false` et ne journalise rien |
| `readTree` puis `toString` : `20.00` → `20.0` | JSON valide, nombre juste, **échelle monétaire perdue** |
| Une projection vidée depuis un event store vide | se présente comme un **succès** (`aggregates: 0`) |
| Un garde-fou qui s'appuie sur un rollback | les tests construisent le service au `new`, donc **sans transaction** : il passerait pour un garde-fou en étant un effacement |
| `@WebMvcTest` sur ce service | échoue sur `ProducerFactory`, loin de la cause |
| `version` non qualifié dans le `where` de la garde | désigne la ligne **existante**, et une garde inversée ne fait qu'**écraser toujours** |
| `updated_at` avancé par une écriture ignorée | le lag devient **toujours optimiste** |

Deux de ces pièges méritent d'être relus ensemble, parce qu'ils sont **symétriques** : la seconde
contrainte unique casse par **excès** d'arbitre, le garde-fou par rollback casse par **absence** de
transaction. Dans les deux cas, ce qui trompe est un mécanisme qui *a l'air* de vérifier.

---

## Comment vérifier

```powershell
./mvnw clean verify -Pintegration -fae
```

Attendu après la phase 8 : **BUILD SUCCESS**, 9 modules, **410 tests unitaires + 159 tests
d'intégration**, 0 échec, en ~3 min.

Les propriétés qui comptent sont celles qui se vérifient **par la négative**, et chacune a son test :

- vider `order_snapshot` ne change **aucune** réponse — si ce test tombe, la photo est devenue une
  donnée à sauvegarder et tout le mécanisme est sans valeur ;
- purger puis reconstruire la projection rend des lignes **égales** aux précédentes ;
- `GET /orders/{id}` ne déclenche **aucune** projection (`verify(summaries, never()).save(any())`) ;
- `order_events`, `order_summary` et `order_snapshot` portent **un seul** index UNIQUE chacun,
  vérifié dans `pg_indexes` ;
- l'empreinte de forme **change** quand un champ est ajouté, retiré, renommé, retypé, ou qu'une
  constante d'enum est renommée — éprouvé sur des records de test, puisqu'on ne peut pas modifier
  `Order` dans un test.

Côté contrat, avant tout enregistrement :

```powershell
# Le corps DOIT partir en octets UTF-8 : -Body <chaîne> sérialise en page ANSI.
Invoke-RestMethod -Uri "http://localhost:8081/compatibility/subjects/shop.order.events.v1-OrderPlaced/versions/latest?verbose=true" `
  -Method Post -ContentType "application/vnd.schemaregistry.v1+json; charset=utf-8" `
  -Body ([System.Text.Encoding]::UTF8.GetBytes($corps))
```

---

## Quand ne PAS faire d'event sourcing

C'est la partie la plus utile de cette fiche, et elle commence par un aveu : **`order-service` n'avait
pas besoin d'event sourcing.** Une commande porte deux événements, personne n'a demandé à rejouer son
histoire, et une table `orders` avec un `status` répondait déjà à la seule question posée. Le pattern
est ici pour être appris, et le dire est plus instructif que de fabriquer après coup une justification
métier.

Le coût, lui, est mesurable et il est devant les yeux : huit tâches, trois tables, deux ports, un
mécanisme d'empreinte par réflexion, une chaîne d'upcasting, un endpoint d'administration — pour
servir un `GET` que deux colonnes servaient déjà. Et ce coût n'est pas payé une fois : **chaque
évolution du domaine le repaie**. Ajouter un champ à l'agrégat périme toutes les photographies ;
ajouter un type d'événement oblige à revoir le repli ; changer la forme d'un événement demande un
upcaster, pour toujours.

Le critère de décision tient en une question : **sait-on nommer une question à laquelle l'état ne
répond pas, et que quelqu'un va réellement poser ?** Si la réponse se cherche, l'histoire est un coût
sans acheteur.

Les signes qu'il ne faut **pas** y aller :

- **L'histoire n'a pas de valeur métier.** Un référentiel, un catalogue, une table de paramètres : on
  veut l'état courant, et l'audit des modifications suffit amplement.
- **L'agrégat n'a aucun invariant qui s'étend sur plusieurs événements.** S'il n'y a rien à replier —
  pas de transition interdite, pas d'état terminal — le repli ne calcule rien qu'un `update`
  n'écrivait pas.
- **La lecture ne tolère pas le délai.** Si le métier exige qu'un `GET` qui suit un `POST` voie le
  résultat, CQRS impose soit un contournement (lire l'écriture), soit un mensonge. Les deux coûtent
  plus cher que de ne pas séparer.
- **Une seule forme de requête domine.** CQRS paie quand les questions sont nombreuses et différentes.
  Pour une seule question, une table suffit.
- **On n'a pas encore de chemin de versionnement.** C'est le piège le moins visible : l'event sourcing
  est confortable jusqu'au **premier** changement de forme d'un événement, et à ce moment-là une base
  d'événements qu'on ne sait pas faire évoluer se referme comme un piège — on ne peut ni les réécrire
  (ce serait détruire des faits) ni les lire. P8-T8 n'est pas un raffinement tardif : c'est ce qui
  rend les sept tâches précédentes utilisables plus de six mois.
- **L'équipe n'a pas d'appétit pour deux modèles.** Écriture et lecture divergent *par conception* :
  deux schémas, deux cycles de vie, une reconstruction à exploiter. Ce n'est pas un surcoût d'outil,
  c'est un surcoût de compréhension partagée.

**Les demi-mesures sont souvent le bon choix, et il y en a trois.** Une table d'audit en ajout seul à
côté de l'état donne l'essentiel de la traçabilité pour une fraction du coût. L'**outbox** — déjà en
place ici depuis la phase 5 — publie une histoire complète sur un topic **sans rien changer au modèle
de stockage** : c'est de l'event *streaming* sans event *sourcing*, et cela suffit à la plupart des
besoins d'intégration. Enfin, une projection de lecture peut être construite sans event store, à
partir des événements consommés, ce qui achète CQRS seul.

Et une règle de portée : l'event sourcing se décide **par agrégat**, jamais par application. Ici il ne
concerne que `Order` ; les quatre autres services gardent un état et s'en portent bien. Vouloir
l'uniformité serait étendre un coût élevé à des endroits où la question ne se pose pas.

---

## Ce que cette phase ne couvre pas

- **Le chemin de la saga n'a pas été exercé en vrai.** L'écriture est branchée (P8-T10) et prouvée
  bout en bout pour `POST /orders` sur l'infra réelle ; `OrderCompleted` et `OrderCancelled` en
  séquence 2 ne le sont que par des tests, les autres services de la saga n'ayant pas été lancés.
- **Les 26 commandes antérieures au branchement restent sans histoire**, et le resteront : leur
  `OrderPlaced` n'a jamais été écrit, et personne ne peut l'inventer. Leur événement terminal est
  donc ignoré par l'appender (`SKIPPED_WITHOUT_HISTORY`, journalisé en WARN) et `GET /orders/{id}`
  rend 404 pour elles. Une reprise serait possible — fabriquer un `OrderPlaced` depuis la table
  d'état — et elle a été écartée : une histoire reconstituée après coup est exactement ce qu'un
  event store existe pour rendre impossible.
- **Les états intermédiaires de la saga ne sont portés par aucun événement.** `PENDING_STOCK` et
  `PENDING_SHIPMENT` vivent dans la table d'état, donc la projection ne les voit pas : une commande
  en cours de saga s'y lit `PENDING_PAYMENT` jusqu'à son événement terminal. Ce n'est pas un retard
  de projection, c'est que ces états ne sont pas des faits de l'agrégat.
- **Le chemin bout en bout contre le registre réel.** Les tests d'intégration montent leur propre
  Kafka par Testcontainers : aucun n'a publié un `OrderPlaced` v2 à travers le sérialiseur Confluent
  contre le Schema Registry. Le schéma est enregistré (`versions=1,2`) et jugé compatible, mais
  `POST /orders` → outbox → topic reste à exercer à la main.
- **Les photographies ne se déclenchent jamais dans ce domaine.** Une commande a au plus deux
  événements, le seuil de production vaut 50. Les tests emploient des seuils de 1 à 5 : c'est le
  mécanisme qui est éprouvé, pas la valeur. Le pattern prend son sens sur un agrégat à longue
  histoire, et il est en place le jour où ce sera le cas.
- **Un changement de *sens* à forme constante** échappe à l'empreinte : décider que `totalAmount`
  devient hors taxes ne se voit pas. Cela se traite en vidant la table, ce qui est sans risque —
  c'est un cache.
- **L'autorisation.** `GET /orders/{id}` rend n'importe quelle commande à qui en connaît
  l'identifiant, `customerId` compris (IDOR, CWE-639), et
  `POST /admin/projections/order-summary/rebuild` purge une table sans authentification. Les deux
  sont inscrits au périmètre de **P12-T8** et **P12-T9**, et le service est lié au loopback en
  attendant.
