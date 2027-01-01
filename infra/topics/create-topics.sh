#!/usr/bin/env bash
# Creation explicite des topics du laboratoire.
# auto.create.topics.enable=false cote broker : rien n'existe sans passer par ici.
#
# Usage (Git Bash) :  bash infra/topics/create-topics.sh
# Equivalent PowerShell : infra/topics/create-topics.ps1
set -euo pipefail

# Git Bash / MSYS sur Windows reecrit tout argument commencant par "/" en chemin Windows :
# "/opt/kafka/bin/kafka-topics.sh" devient "C:/Program Files/Git/opt/..." et docker exec
# echoue en 127. MSYS_NO_PATHCONV=1 desactive cette conversion. Sans effet sur Linux/macOS.
export MSYS_NO_PATHCONV=1

CONTAINER="${KAFKA_CONTAINER:-kafka}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:19092}"
KT="/opt/kafka/bin/kafka-topics.sh"

# Un broker authentifie exige un fichier de proprietes client (P12-T4) ; le broker en clair le
# refuse. D'ou un tableau vide par defaut plutot qu'une chaine vide : « --command-config "" »
# ferait echouer la commande sur un fichier introuvable.
#   KAFKA_CONTAINER=kafka-secure KAFKA_BOOTSTRAP=localhost:9094 \
#     KAFKA_COMMAND_CONFIG=/tmp/app.properties bash infra/topics/create-topics.sh
# Le profil `cluster` de P12-T6 a trois noeuds : les memes topics s'y creent en replication 3
# avec min.insync.replicas=2. Les valeurs par defaut restent celles du broker unique, donc
# lancer ce script sans rien poser ne change pas de comportement.
#   KAFKA_CONTAINER=kafka-1 KAFKA_BOOTSTRAP=localhost:19092 \
#     KAFKA_REPLICATION_FACTOR=3 KAFKA_MIN_ISR=2 bash infra/topics/create-topics.sh
REPLICATION="${KAFKA_REPLICATION_FACTOR:-1}"
MIN_ISR="${KAFKA_MIN_ISR:-}"

declare -a AUTH=()
if [[ -n "${KAFKA_COMMAND_CONFIG:-}" ]]; then
  AUTH=("--command-config" "${KAFKA_COMMAND_CONFIG}")
fi

# create_topic <nom> <partitions> <politique> [retention_ms]
create_topic() {
  local name="$1" partitions="$2" policy="$3" retention="${4:-}"
  local -a cfg=("--config" "cleanup.policy=${policy}")
  # WHY pose sur le TOPIC et pas seulement sur le broker : le defaut du broker ne s'applique
  # qu'a la creation, et un topic cree avant le reglage le garde. L'ecrire ici rend la
  # garantie lisible dans `--describe`, donc verifiable.
  if [[ -n "${MIN_ISR}" ]]; then
    cfg+=("--config" "min.insync.replicas=${MIN_ISR}")
  fi
  if [[ -n "${retention}" && "${policy}" == "delete" ]]; then
    cfg+=("--config" "retention.ms=${retention}")
  fi
  if [[ "${policy}" == "compact" ]]; then
    # Compaction agressive : utile pour voir l'effet rapidement en dev.
    cfg+=("--config" "min.cleanable.dirty.ratio=0.1" "--config" "segment.ms=60000")
  fi

  echo "  -> ${name} (${partitions}p, ${policy})"
  docker exec -i "${CONTAINER}" "${KT}" \
    --bootstrap-server "${BOOTSTRAP}" \
    ${AUTH[@]+"${AUTH[@]}"} \
    --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor "${REPLICATION}" \
    "${cfg[@]}" > /dev/null
}

ONE_DAY=86400000
SEVEN_DAYS=604800000
THIRTY_DAYS=2592000000

echo "Topics metier :"
# Cle = orderId pour tout ce qui concerne la commande : garantit l'ordre par commande.
create_topic "shop.order.events.v1"     3 delete "${SEVEN_DAYS}"
create_topic "shop.payment.events.v1"   3 delete "${SEVEN_DAYS}"
# Cle = sku : l'ordre qui compte ici est celui des mouvements d'un article.
create_topic "shop.inventory.events.v1" 3 delete "${SEVEN_DAYS}"
create_topic "shop.shipping.events.v1"  3 delete "${SEVEN_DAYS}"

# Cle = customerId : une alerte appartient au client, et deux alertes du meme client doivent
# rester ordonnees. Alimente par une topologie Kafka Streams (P9-T5) et non par l'outbox d'un
# service : il n'y a aucun changement d'etat en base a publier, seulement une derivation du flux.
echo "Detection d'anomalie (phase 9) :"
create_topic "shop.fraud.events.v1"     3 delete "${THIRTY_DAYS}"

# Cle = sku, et ici la cle est aussi celle de la COMPACTION. Ce topic porte des ETATS
# ("il en reste 3"), la ou shop.inventory.events.v1 porte des DELTAS ("3 ont ete reserves") :
# compacter des deltas fausserait la somme, compacter des etats est exactement ce qu'il faut.
# Pas de retention par duree, pas d'etage de retry, pas de DLT — il se lit comme une table.
echo "Etat du stock, compacte (phase 9, P9-T10) :"
create_topic "shop.inventory.state.v1"  3 compact

echo "Snapshots d'agregat, compacte (phase 8) :"
# Compacte : la derniere valeur par cle est conservee indefiniment. C'est la bonne politique
# pour un SNAPSHOT (un etat par agregat) et la MAUVAISE pour un journal d'evenements. Mesure en
# P12-T2, sur les 228 evenements reellement en base : clees par orderId et compactees, il en
# reste 114, et les 114 survivants sont TOUS des OrderCancelled. Chaque OrderPlaced a disparu,
# donc plus aucun agregat n'est reconstructible — la compaction garde la reponse et jette la
# question. Le journal vit en base (order_events, cle primaire (aggregate_id, sequence)) ; ce
# topic attend des snapshots d'agregat, et reste vide jusqu'a ce qu'on en publie.
create_topic "shop.order.store.v1"      3 compact

# Laboratoire des transactions (phase 7). 1 partition : l'experience P7-T4 observe le dernier
# offset stable (LSO) d'une partition, donc il faut pouvoir la designer sans ambiguite. Retention
# courte : on y abandonne des records et on y laisse des transactions pendantes expres.
echo "Laboratoire transactions (phase 7) :"
create_topic "shop.lab.transactions.v1" 1 delete "${SEVEN_DAYS}"

# Banc de mesure du cout de l'exactly-once (phase 7, P7-T5). 3 partitions, comme les topics
# metier : le commit d'une transaction ecrit un marqueur PAR PARTITION touchee, donc mesurer sur
# une seule partition sous-estimerait le cout qu'on cherche a chiffrer. Topic SEPARE du
# laboratoire P7-T4 : le banc y ecrit des centaines de milliers de records, ce qui rendrait
# illisible un topic ou l'on va compter des offsets a la main. Retention 1 jour : ces records
# n'ont aucune valeur passe la mesure.
echo "Banc de mesure EOS (phase 7) :"
create_topic "shop.lab.throughput.v1" 3 delete "${ONE_DAY}"

echo "Retry + DLT (phase 4) :"
for base in shop.order.events.v1 shop.payment.events.v1 shop.inventory.events.v1 shop.shipping.events.v1; do
  create_topic "${base}.retry-1" 3 delete "${SEVEN_DAYS}"
  create_topic "${base}.retry-2" 3 delete "${SEVEN_DAYS}"
  # DLT a 1 partition : volume faible, et l'ordre global y est plus lisible pour le diagnostic.
  create_topic "${base}.dlt"     1 delete "${THIRTY_DAYS}"
done

echo
echo "Topics existants :"
docker exec -i "${CONTAINER}" "${KT}" --bootstrap-server "${BOOTSTRAP}" ${AUTH[@]+"${AUTH[@]}"} --list | sort
