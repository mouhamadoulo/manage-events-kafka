# ADR-010 — Une identite par service, et ses droits et rien d'autre

* Statut : accepte
* Date : 2026-12-31
* Tache : P12-T5
* Remplace / complete : [ADR-009](ADR-009-authentification-et-chiffrement.md)

## Contexte

ADR-009 a donne au broker une authentification (SASL/SCRAM-SHA-512) et un transport chiffre (TLS),
et il annoncait sa propre limite : `eda-app` etait un compte **unique** pour les six services. Il
authentifiait, mais il ne distinguait personne. Aucune ACL ne pouvait donc dire « payment-service
n'ecrit pas dans `shop.inventory.events.v1` », puisque payment-service et inventory-service etaient
le meme utilisateur.

Et sans `authorizer.class.name`, le broker ne posait meme pas la question : SCRAM repond « qui
es-tu », jamais « as-tu le droit ». Les deux moities sont independantes, et c'est la seconde qui
manquait.

## Decisions

### 1. `StandardAuthorizer`, et le refus par defaut

Les ACLs vivent dans le log de metadonnees de KRaft : aucun stockage externe, aucune dependance a
ZooKeeper. La valeur de `allow.everyone.if.no.acl.found` est posee **explicitement a `false`**,
alors que son defaut est `true`.

Ce defaut est un piege a deux detentes. Un cluster dont aucune ACL n'a encore ete posee se comporte
exactement comme un cluster sans authorizer, donc « j'ai active l'authorizer » et « mes clients sont
cloisonnes » paraissent la meme chose. Et la regle est evaluee **par ressource** : le jour ou une
seule ACL est posee sur un topic, ce topic devient le seul protege pendant que tous les autres
restent ouverts. Le defaut ne s'eteint pas quand on commence a s'en servir — il reste, et il ne
couvre plus que ce qu'on a oublie.

### 2. Une identite par service, derivee du nom de l'application

Huit credentials SCRAM sont amorces au formatage : `admin`, `eda-app`, et un par service. Cote
client, le profil Spring partage ne porte pas six lignes mais une seule :

```yaml
username="${KAFKA_APP_USER:${spring.application.name}}"
```

Six identites pour un fichier unique, et aucune occasion de divergence entre copies — le defaut
que P12-T4 avait deja ecarte en gardant **un** profil dans `common-kafka`.

Le mot de passe, lui, reste commun aux six. C'est assume : ce que la tache enseigne est le
cloisonnement par **identite**, pas la gestion de six secrets. En production, un secret par
identite, et il ne vient pas du depot.

### 3. `eda-app` survit, sans aucune ACL

Le compte de P12-T4 reste, et il n'a aucun droit. S'en servir authentifie parfaitement et fait
refuser chaque operation — mesure a l'appui : `TopicAuthorizationException` sur une ecriture dans
`shop.order.events.v1`. C'est la demonstration la plus courte de la difference entre
authentification et autorisation, et elle tient en une ligne de configuration cliente.

### 4. Les droits sont derives du code, et le garde-fou refuse les deux sens de l'ecart

Une liste d'ACLs est le type de declaration que rien ne verifie, et ses deux defauts sont muets et
de sens opposes. Une ACL **en trop** ne provoque jamais d'erreur : elle elargit silencieusement un
service, et le cloisonnement que la tache pretend etablir n'existe plus sans qu'une ligne ne change.
Une ACL **manquante** ne se voit qu'au premier usage du droit — qui peut etre une republication en
DLT, donc le jour d'une panne, ou le refus d'ecrire se melange aux symptomes de la panne elle-meme.

`SecureAclsWiringTest` relit donc les sources Java et les `application.yml` des six services, en
derive la matrice, et refuse toute difference avec `create-acls.sh` **dans les deux sens**. Meme
methode que `SchemaCoherenceTest` apres la tautologie de P9-T5 : partir de ce que la declaration ne
controle pas.

Ce que la derivation attrape et qu'une relecture ne voit pas : un service ecrit les etages de retry
et la DLT de **chaque topic qu'il consomme**, parce que le `DeadLetterPublishingRecoverer` derive sa
destination du topic **source**. Rien dans le code du service ne les nomme. Ajouter un
`@KafkaListener` ajoute donc trois droits d'ecriture invisibles.

### 5. Le listener du controleur a une identite, et c'est son certificat

P12-T4 avait ferme ce listener sur le loopback, en le laissant en PLAINTEXT. Des qu'un authorizer
existe, son principal `User:ANONYMOUS` devient une question qu'il faut trancher — et en faire un
super-utilisateur serait le plus court chemin pour annuler toute la tache : n'importe quel processus
du conteneur joignant ce port deviendrait administrateur du cluster.

Le listener passe donc en **mTLS** : le broker se presente avec le certificat qu'il a deja, aucun
secret de plus, et son principal devient le sujet du certificat. Avec un piege au passage, paye :
ce principal est le sujet **complet** au format RFC 2253, pas son CN.

```
super.users=User:admin;User:CN=localhost,OU=labo,O=manage-events-kafka,C=FR
```

Ecrire `User:CN=localhost` compile, demarre, et le broker se refuse l'acces a lui-meme —
`ClusterAuthorizationException ... needs CLUSTER_ACTION permission`, en boucle, puis sortie en code
1. Le message ne nomme ni le principal attendu ni celui qui a ete calcule, donc rien n'indique que
le nom est seulement **incomplet** ; on soupconne la poignee de main TLS, qui a pourtant
parfaitement reussi (`securityProtocol=SSL` dans la trace). Le separateur des super-utilisateurs est
le point-virgule, justement parce qu'un DN contient des virgules.

Consequence collaterale : le healthcheck sondait ce port en clair. Un client en clair sur un port
TLS lit l'en-tete de l'enregistrement TLS comme une taille de reponse Kafka et tente d'allouer ce
nombre d'octets — `OutOfMemoryError: Java heap space`, qui ne nomme ni TLS ni le port. La sonde
recoit donc un fichier de proprietes ecrit par l'entrypoint, et presente le meme certificat.

### 6. Kafka Streams : un prefixe par `application.id`, pas un droit global

`auto.create.topics.enable` vaut `false` et `create-topics.sh` tourne sous `admin`, donc **aucun**
service n'a besoin de droit sur la ressource `Cluster`. Sauf que Kafka Streams cree et gere ses
propres topics internes. La reponse est une ACL **prefixee** par `application.id`, et non un droit
de creation global — avec un identifiant par **fonction** du binder, chaque fonction etant une
instance `KafkaStreams` a part (piege de P9-T3). Mesure : 7 topics internes crees, moteur `RUNNING`,
zero refus.

Meme raisonnement pour le `transactional.id` d'`inventory-service` : motif **prefixe**, le suffixe
etant tire par instance, donc une ACL litterale ne couvrirait que la premiere — la seconde echouerait
a `initTransactions()`.

## Consequences

**Ce qui devient visible.** `/admin/dlt/replay` prend son topic en parametre et n'en valide que la
*forme* (`shop.*.dlt`). Sans ACL, `notification-service` peut donc lire la DLT de n'importe quel
autre service et y republier : il est de fait un administrateur. Mesure apres ACLs : sa propre DLT
lisible, `shop.payment.events.v1.dlt` refusee. Le broker dit ce qu'une validation d'entree ne peut
que promettre — et qu'une refactorisation peut relacher.

**Ce qui devient plus rigide.** Changer la LISTE des comptes SCRAM demande un volume neuf, les
credentials vivant dans les metadonnees (changer un seul mot de passe se fait a chaud par
`kafka-configs --alter`). Et ajouter un `@KafkaListener` a un service demande desormais de relancer
`create-acls.sh` : le garde-fou le dira, mais au build, pas a l'execution.

**Ce qui n'est pas fait.** Les ACLs ne couvrent pas Kafka UI ni le Schema Registry, qui parlent au
broker en clair — ils ne sont pas sur `kafka-secure`. Le jour ou ils y seraient, le registre aurait
besoin de droits sur `_schemas`.

## Alternatives ecartees

- **`super.users=User:ANONYMOUS`** pour garder le controleur en clair. Une ligne, et toute la tache
  annulee : tout processus du conteneur atteignant ce port serait administrateur.
- **`ssl.principal.mapping.rules`** pour reduire le DN a son CN. Fonctionnerait, et masquerait ce
  que mTLS donne vraiment comme identite. Le DN entier est plus verbeux et plus honnete.
- **Un droit `Cluster:Create`** pour Kafka Streams. Donnerait a un service le droit de creer
  n'importe quel topic, la ou un prefixe par `application.id` suffit.
- **Un mot de passe par service.** Correct, et hors sujet pour un labo : six secrets a poser et a
  faire tourner n'enseignent rien sur les ACLs.
- **Generer `create-acls.sh` depuis les sources.** Supprimerait la divergence a la racine, et
  supprimerait aussi l'artefact qu'on lit pour apprendre. Le garde-fou garde la lisibilite et la
  justesse a la fois.
