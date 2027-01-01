#!/usr/bin/env bash
# Aligne les topics INTERNES compactes de Kafka Streams sur la configuration des topics metier
# compactes (P12-T2, docs/adr/ADR-007-compaction-et-retention.md).
#
# Usage (Git Bash) :  bash infra/topics/align-internal-topics.sh
# Equivalent PowerShell : infra/topics/align-internal-topics.ps1
#
# POURQUOI un script a part, et non une ligne de plus dans create-topics.sh. Les changelogs ne
# sont pas crees ici : Kafka Streams les cree lui-meme, par l'AdminClient, au premier demarrage
# d'une topologie a etat. Ils n'existent donc pas encore quand l'amorcage tourne, et leurs noms
# derivent des application.id — les ecrire en dur ferait une declaration parallele de plus, qui
# divergerait au premier renommage. Ce script ne contient aucun nom : il demande la liste au
# broker et filtre sur le suffixe que Streams garantit.
#
# POURQUOI c'est necessaire. spring.cloud.stream.kafka.streams.binder.configuration.topic.* ne
# vaut qu'a la CREATION du topic interne : mesure en P12-T2, les quatre changelogs deja crees
# n'ont rien recu apres un redemarrage complet du service avec la configuration en place. Et sans
# segment.ms, un changelog de labo garde UN seul segment, l'actif, que le nettoyeur ne touche
# jamais — la compaction est declaree et n'arrive pas. A lancer une fois, apres avoir ajoute la
# configuration ; les changelogs crees ensuite la recoivent d'eux-memes.
#
# Sans danger : la compaction d'un changelog de KTable ne garde que la derniere valeur par cle,
# qui est exactement ce que le store relit. Reversible par --delete-config.
set -euo pipefail

export MSYS_NO_PATHCONV=1

CONTAINER="${KAFKA_CONTAINER:-kafka}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:19092}"
KT="/opt/kafka/bin/kafka-topics.sh"
KC="/opt/kafka/bin/kafka-configs.sh"

# Memes valeurs que la branche compact de create-topics.sh, a une exception documentee :
# segment.ms est a 10 minutes et non 60 secondes. Un segment par minute borne mal le nombre de
# fichiers d'un changelog de fenetre, dont la retention calculee atteint 31 jours (P9-T7).
SEGMENT_MS=600000
DIRTY_RATIO=0.1

aligned=0
skipped=0

for topic in $(docker exec -i "${CONTAINER}" "${KT}" \
    --bootstrap-server "${BOOTSTRAP}" --list 2>/dev/null | grep -E 'changelog$' || true); do

  policy=$(docker exec -i "${CONTAINER}" "${KC}" \
      --bootstrap-server "${BOOTSTRAP}" --describe \
      --entity-type topics --entity-name "${topic}" 2>/dev/null \
      | grep -o 'cleanup.policy=[a-z,]*' | head -1 || true)

  if [[ "${policy}" != *compact* ]]; then
    # Un changelog non compacte n'existe pas dans ce depot, mais le dire est moins cher que de
    # le supposer : un store sans compaction est un store dont l'etat ne se reconstruit pas.
    echo "  -- ${topic} (${policy:-politique inconnue}) : non compacte, laisse tel quel"
    skipped=$((skipped + 1))
    continue
  fi

  echo "  -> ${topic} (${policy})"
  docker exec -i "${CONTAINER}" "${KC}" \
      --bootstrap-server "${BOOTSTRAP}" --alter \
      --entity-type topics --entity-name "${topic}" \
      --add-config "segment.ms=${SEGMENT_MS},min.cleanable.dirty.ratio=${DIRTY_RATIO}" > /dev/null
  aligned=$((aligned + 1))
done

echo "Changelogs alignes : ${aligned} (ignores : ${skipped})"
if [[ "${aligned}" -eq 0 ]]; then
  # Zero aligne n'est pas un succes : c'est soit un broker sans topologie Streams demarree, soit
  # un filtre qui ne reconnait plus le suffixe. Les deux meritent d'etre vus.
  echo "ATTENTION : aucun changelog trouve. Les topologies Kafka Streams ont-elles demarre ?" >&2
fi
