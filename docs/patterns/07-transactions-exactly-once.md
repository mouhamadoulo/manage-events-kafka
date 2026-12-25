# 07 — Ce que l'exactly-once garantit vraiment, et les trois frontières qu'il ne franchit pas

> Phase 7. Code : `inventory-service` (le seul service transactionnel),
> `common-kafka/src/main/java/com/formation/eda/kafka/reliability/ConsumerReliabilityConfiguration.java`,
> `ConsumerIsolationLevelValidator`, `DatabaseTransactionManagerValidator`.
> Expériences : `infra/experiments/p7-t4-crash-transaction.ps1`, `infra/experiments/p7-t5-eos-debit.ps1`.
> À lire avec [05 — outbox transactionnel](05-outbox-transactionnel.md), dont cette fiche est le
> complément et non le remplaçant.

---

## Le problème

Le mot **« exactly-once »** promet une chose et en livre une autre, et c'est tout l'enjeu de cette
phase.

Ce que le mot fait entendre : *« l'effet se produit exactement une fois »*. Ce que Kafka garantit :
*« les records d'une transaction sont visibles en tout-ou-rien pour un lecteur qui le demande, et
les offsets consommés se déplacent avec eux »*. Les deux phrases ne parlent pas de la même chose.
La seconde est une propriété de **records dans un cluster Kafka**. La première est une propriété
du **monde**, et Kafka n'a aucune prise dessus.

Le malentendu n'est pas théorique : il conduit à écrire un listener qui envoie un mail à
l'intérieur d'une transaction Kafka en croyant que le mail sera annulé si la transaction l'est.

---

## Le mécanisme — ce qui est réellement atomique

Un producteur transactionnel porte un `transactional.id`. Au premier envoi il s'enregistre auprès
d'un **coordinateur de transaction** (une partition du topic interne `__transaction_state`), puis :

```
beginTransaction()
  │
  ├─ send(p0) ──► AddPartitionsToTxn(p0)      au coordinateur, une fois par partition
  ├─ send(p1) ──► AddPartitionsToTxn(p1)
  ├─ send(p0)      (déjà déclarée, rien de plus)
  │
  ├─ sendOffsetsToTransaction(...)            les offsets consommés DANS la transaction
  │
  └─ commitTransaction() ──► EndTxn
                              │
                              └─ le coordinateur écrit un MARQUEUR DE CONTRÔLE
                                 dans CHAQUE partition touchée, p0 et p1
```

Trois conséquences qui ne sont pas intuitives :

**1. Un record abandonné n'est pas effacé — il est écrit, et un marqueur le cache.** L'atomicité
est donc une propriété de **lecture** : elle n'existe que pour un consumer en
`isolation.level=read_committed`. Un seul consumer resté sur le défaut (`read_uncommitted`) et
toute la garantie tombe, sans un mot.

**2. Les offsets font partie de la transaction, et c'est ce qui crée le pattern.**
`sendOffsetsToTransaction()` écrit dans `__consumer_offsets`, qui est un topic comme un autre. Le
cycle *consommer → traiter → produire* devient atomique parce que **l'avancement du consumer est
lui-même un record de la transaction**. C'est le seul endroit où Kafka fait mieux qu'un producteur
idempotent.

**3. La portée est exactement : un producteur, N partitions du même cluster, plus les offsets.**
Rien d'autre. Ni une base de données, ni un appel HTTP, ni un autre cluster.

---

## Les trois frontières

### 1. La base de données — deux gestionnaires, pas un

`KafkaTransactionManager` et `JdbcTransactionManager` sont deux objets distincts qui commitent deux
ressources distinctes. Un listener `@Transactional` exécuté dans une transaction Kafka a donc
**deux** commits successifs, et une fenêtre entre les deux :

```
   transaction Kafka ouverte par le conteneur
      transaction base ouverte par @Transactional
         INSERT mouvement de stock
      COMMIT base            ◄── si le processus meurt ICI,
   COMMIT Kafka                  la base a commité et Kafka non : l'événement sera
                                 reconsommé, et seule l'idempotence consumer sauve la mise
```

Il n'y a pas de 2PC : Kafka ne participe pas à un commit à deux phases. **La seule sortie connue
reste l'outbox** — n'avoir qu'**une** ressource dans la transaction métier (fiche 05).

Et cette frontière se paie d'une façon particulièrement vicieuse ici : poser
`spring.kafka.producer.transaction-id-prefix` **supprime** le gestionnaire de transaction de la
base. `DataSourceTransactionManagerAutoConfiguration` est `@ConditionalOnMissingBean(TransactionManager.class)`,
et l'apparition du `KafkaTransactionManager` la désactive. Tous les `@Transactional` du dépôt étant
non qualifiés, chaque instruction SQL serait partie en **auto-commit** à l'intérieur d'une
transaction de producteur Kafka — l'outbox et son état écrits séparément, c'est-à-dire la propriété
même pour laquelle le pattern existe, détruite **sans une ligne de code modifiée et sans une seule
erreur**. D'où `DatabaseTransactionManagerValidator`, qui lève au démarrage.

### 2. Les effets de bord externes — mail, HTTP, SMS, paiement

C'est la frontière que la tâche nomme, et c'est la plus simple à énoncer : **`abortTransaction()`
ne rappelle pas un mail.**

```java
@KafkaListener(topics = Topics.ORDER_EVENTS)
void on(OrderPlaced event) {
    mailer.send(event.customerId(), "Votre commande est confirmée");  // ← parti. Définitivement.
    repository.save(...);                                            // ← lève
}                                                                     // ← transaction abandonnée
```

La transaction Kafka est abandonnée, l'événement sera rejoué, et le client recevra **un second
mail**. L'EOS n'a rien empêché, parce que l'effet n'est pas dans son périmètre. Pire : il donne
l'impression qu'il l'est.

Trois propriétés manquent à un effet externe, et aucune ne peut être ajoutée depuis Kafka :

| | Record Kafka | Mail / appel HTTP |
|---|---|---|
| annulable | oui, par un marqueur d'abandon | **non** |
| rejouable sans effet | oui, les doublons sont filtrés à la lecture | **non**, sauf si le destinataire déduplique |
| atomique avec le reste | oui, dans la transaction | **non** |

La seule parade est **à l'autre bout** : une clé d'idempotence que le service distant reconnaît
(`Idempotency-Key` sur l'API de paiement, un identifiant de message côté passerelle mail). C'est
alors le destinataire qui garantit l'unicité, pas nous — et s'il ne le fait pas, l'unicité n'existe
nulle part. Deuxième parade, interne : repousser l'effet **hors** du listener, dans une table
d'effets à produire relue par un processus séparé — soit exactement une outbox, appliquée à autre
chose que Kafka.

### 3. La chaîne de lecture — une garantie qui se configure chez les autres

« Consumer aval » ne désigne pas les services en aval : il désigne **tous les consumers d'un topic
qu'un producteur transactionnel alimente**. Et dans ce dépôt ces topics sont partagés —
`inventory-service` republie transactionnellement vers `shop.order.events.v1.retry-N`, que
**quatre** services consomment, chacun dans son groupe.

Un service qui ne produit rien de transactionnel est donc concerné quand même, et il le devient
**sans qu'une ligne de son code ne change**. `isolation.level=read_committed` se pose donc sur les
cinq services, pas sur celui qui produit — et comme une configuration ne se compile pas,
`ConsumerIsolationLevelValidator` lit ce que la fabrique a **réellement** reçu
(`ConsumerFactory.getConfigurationProperties()`), pas ce que l'`application.yml` prétend.

---

## Ce qu'il reste à l'EOS dans cette architecture — et pourquoi c'est la bonne nouvelle

Le constat est inconfortable et il faut l'écrire tel quel : **dans ce dépôt, les transactions Kafka
ne couvrent presque rien.** Les publications issues d'un changement d'état passent par l'outbox,
qui règle déjà l'atomicité base ↔ Kafka. Ce qu'il reste au périmètre transactionnel est la jambe
*consommer → republier* : les reports vers les étages de retry et la DLT, et l'avancement des
offsets qui va avec.

Ce n'est pas un contretemps, c'est le résultat. **L'outbox et l'EOS résolvent deux problèmes
adjacents, jamais le même :**

| | Ce qui est rendu atomique | Ce qui reste dehors |
|---|---|---|
| **Outbox** (fiche 05) | l'état en base **et** l'intention de publier | la publication elle-même, qui peut dupliquer — d'où l'idempotence consumer |
| **Transactions Kafka** | des records Kafka **et** les offsets consommés | la base, et tout effet externe |
| **Idempotence consumer** (fiche 04) | rien — elle *absorbe* les doublons | un effet externe non idempotent |

Les trois ensemble couvrent le chemin complet. Aucun des trois ne peut être retiré, et aucun ne
remplace l'autre. Une architecture qui choisit l'outbox arrive donc en phase 7 avec peu à gagner —
et **c'est le signe que le choix de la phase 5 était le bon**, pas que la phase 7 est inutile :
elle est ce qui permet de le dire avec un chiffre plutôt qu'avec une intuition.

---

## Le coût, chiffré (P7-T5)

**Une transaction coûte environ 2 ms, et ce coût ne dépend pas du nombre de records qu'elle
contient** — un `AddPartitionsToTxn`, un `EndTxn`, et un marqueur par partition touchée, quoi qu'on
envoie entre les deux. Le coût *par record* vaut donc `2 ms / txSize`.

| Scénario (20 000 records, 3 partitions) | médiane msg/s | dispersion |
|---|---|---|
| `acks=1`, sans idempotence | 250 000 | 37 % |
| `acks=all` + idempotence, **sans** transaction *(le témoin)* | 253 164 | 10 % |
| transactionnel, 1 record par transaction | **507** | 14 % |
| transactionnel, 10 records | 4 903 | 19 % |
| transactionnel, 100 records | 46 838 | 2 % |
| transactionnel, 1 000 records | 256 410 | 45 % |

**Le point d'équilibre se calcule** : un record coûte 3,95 µs, l'en-tête de transaction
`2 000 µs / txSize` par record. Les deux s'égalisent à **txSize ≈ 500**. Au-delà, les transactions
sont gratuites ; en deçà, elles dominent tout. Or la saga commite **une transaction par lot de
poll**, et `max.poll.records` vaut **500** par défaut : elle tombe pile au seuil. Le réflexe
« une transaction par événement, pour être sûr » plafonnerait un service à **507 msg/s**, soit 500
fois moins, pour une garantie identique.

Deux précautions sans lesquelles ces chiffres seraient faux :

- **le témoin doit être idempotent.** Un producteur transactionnel *force*
  `enable.idempotence=true`, donc `acks=all` : le comparer à un producteur par défaut imputerait
  aux transactions le coût de la durabilité. Ici cet écart est **nul** (250 000 contre 253 164) —
  mais c'est vrai de ce banc seulement, `replication.factor=1` sur un broker unique en loopback
  n'attendant qu'un fsync sans réseau ;
- **la dispersion fait partie du résultat.** La pire dispersion observée *dans* un scénario est de
  **45 %** : l'écart témoin → plancher (1 %) ne veut donc rien dire, alors que celui vers
  txSize=100 (81 %) en veut un.

**Côté consumer, `read_committed` ne coûte rien en débit** : 483 500 records livrés à l'identique
dans les deux niveaux d'isolation, à 2 % près sur la durée. Les marqueurs occupent le log mais ne
sont jamais livrés au client. Son coût est un coût d'**attente**, et il est **conditionnel** — il
n'apparaît qu'au moment où une transaction reste ouverte.

---

## Comment le casser, pour voir l'échec

**1. Le crash au milieu d'une transaction** (`p7-t4-crash-transaction.ps1`). Il y a **deux** façons
de ne pas commiter, et les tutoriels n'en montrent qu'une :

| | Marqueur écrit | Ce que voit `read_committed` |
|---|---|---|
| `abortTransaction()` — l'abandon **propre** | oui, tout de suite | saute les records, sans attendre |
| processus tué, transaction **laissée ouverte** | non | **rien**, ni les records ni ce qui les suit |

Dans le second cas, le LSO reste collé **avant** les records : un record **non transactionnel**
écrit après par un autre producteur est retenu lui aussi. Mesuré : **23 s** pour un
`transaction.timeout.ms` de 30 s, le temps que le broker écrive le marqueur à la place du
producteur disparu. **Un crash ne fait pas perdre la garantie, il la fait attendre.**

**2. Repasser un consumer en `read_uncommitted`** : il voit immédiatement les records abandonnés.
C'est la démonstration que l'atomicité est une propriété de lecture, et que la garantie se perd
chez le lecteur, pas chez le producteur.

**3. Retirer le `@Bean @Primary JdbcTransactionManager`** d'un service transactionnel : le contexte
démarre, les tests passent, et chaque instruction SQL part en auto-commit. **Aucune erreur, aucun
log.** C'est la panne la plus silencieuse de la phase, et `DatabaseTransactionManagerValidator`
existe uniquement pour la transformer en échec au démarrage.

---

## Les pièges payés, et ce qui les rend invisibles

Tous sont consignés dans `CLAUDE.md` §5 ; ce qui suit est ce qu'ils ont en commun.

| Piège | Pourquoi il ne se voit pas |
|---|---|
| `transaction-id-prefix` supprime le gestionnaire de transaction de la base | les écritures réussissent, une par une |
| Deux fabriques du même préfixe se barrièrent dans la même JVM | l'erreur arrive au commit **suivant**, loin de la cause |
| `KafkaTemplate` fige `transactional` dans son **constructeur** | deux lignes dans le mauvais ordre ; l'erreur désigne le recoverer |
| `setTransactionManager` au lieu de `setKafkaAwareTransactionManager` | **compile, démarre et fonctionne** — sans mettre les offsets dans la transaction |
| `isolation.level` oublié sur un seul des cinq services | ce service ne produit rien de transactionnel : rien dans son code ne le désigne |
| `EmbeddedKafkaKraftBroker` ne force pas `transaction.state.log.replication.factor` | `initTransactions()` attend `max.block.ms` puis lève, sans mentionner la réplication |
| `createProducer()` appelle **déjà** `initTransactions()` | le second appel rend un `500` au corps vide |
| Un lecteur de test naïf (un seul `poll`, ou une borne d'offset) | il **ment comme un fait sur Kafka**, et un test au vert l'a confirmé une fois |

Le dénominateur commun : **une transaction mal câblée ne lève pas, elle dégrade**. Le système
continue de fonctionner, simplement sans la propriété pour laquelle on a payé. C'est pourquoi cette
phase produit trois garde-fous qui lèvent au démarrage plutôt que trois paragraphes de
documentation.

---

## Comment vérifier

```powershell
./mvnw -pl inventory-service test -Dtest=KafkaTransactionTest -Dsurefire.failIfNoSpecifiedTests=false
```

```powershell
./infra/experiments/p7-t4-crash-transaction.ps1
```

```powershell
./infra/experiments/p7-t5-eos-debit.ps1
```

Les garde-fous, eux, se vérifient en les cassant : retirer `isolation.level` d'un `application.yml`,
ou le `@Primary` d'un gestionnaire de transaction, doit empêcher le service de **démarrer**. Un
garde-fou qu'on n'a jamais vu lever est une hypothèse, pas une vérification — et le dépôt a déjà
payé une constante accompagnée d'un commentaire « doit rester égale à » qui ne vérifiait rien.

---

## Ce que cette phase ne couvre pas

- **Les effets de bord externes**, par construction. La parade est une clé d'idempotence reconnue
  par le destinataire, ou une table d'effets relue par un processus séparé.
- **L'EOS entre deux clusters.** Un `transactional.id` vit dans un cluster ; une réplication
  inter-clusters (MirrorMaker) ne transporte pas l'atomicité.
- **Le réglage de `max.poll.records`**, laissé au défaut de 500 — le banc montre que c'est le bon
  ordre de grandeur, pas que c'est la valeur optimale pour cette charge.
- **L'authentification** du broker et des endpoints de laboratoire, prévue en phase 12. Toute
  l'infra locale est en PLAINTEXT.
