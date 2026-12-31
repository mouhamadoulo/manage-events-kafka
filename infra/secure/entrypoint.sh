#!/usr/bin/env bash
# Point d'entree du broker securise (P12-T4). LABORATOIRE UNIQUEMENT.
#
# Remplace le point d'entree de l'image apache/kafka. Raison, et elle est la lecon de la tache :
# l'image formate le stockage par kafka.docker.KafkaDockerWrapper, qui n'offre AUCUN moyen de
# passer --add-scram. Or sans credential dans les metadonnees, un broker dont l'inter-broker est
# en SASL n'a personne a qui s'authentifier — pas meme lui-meme. C'est le probleme de l'oeuf et
# de la poule de SCRAM en KRaft : on ne peut pas creer le premier utilisateur par un client, qui
# aurait besoin d'etre authentifie pour cela. --add-scram au formatage est la seule reponse.
set -euo pipefail

GABARIT=/etc/kafka/secure/server.properties.template
CONFIG=/opt/kafka/config/server.properties
DONNEES=/var/lib/kafka/data

: "${CLUSTER_ID:?CLUSTER_ID est obligatoire}"
: "${KAFKA_ADMIN_PASSWORD:?KAFKA_ADMIN_PASSWORD est obligatoire}"
: "${KAFKA_APP_PASSWORD:?KAFKA_APP_PASSWORD est obligatoire}"
: "${KAFKA_SSL_PASSWORD:?KAFKA_SSL_PASSWORD est obligatoire}"

echo "===> Configuration depuis le gabarit"
# Les mots de passe ne sont pas dans le depot : ils arrivent par l'environnement du compose.
# sed avec | comme separateur, un mot de passe pouvant contenir des /.
sed -e "s|__ADMIN_PASSWORD__|${KAFKA_ADMIN_PASSWORD}|g" \
    -e "s|__SSL_PASSWORD__|${KAFKA_SSL_PASSWORD}|g" \
    "$GABARIT" > "$CONFIG"

if [ ! -f "$DONNEES/meta.properties" ]; then
  echo "===> Premier demarrage : formatage du stockage avec les credentials SCRAM amorces"
  # admin   : l'inter-broker, et les outils en ligne de commande.
  # eda-app : les six services Spring. P12-T5 eclatera ce compte en un par service, avec ses ACLs
  #           — un seul compte applicatif ne distingue personne, donc n'autorise rien finement.
  #
  # Les mots de passe apparaissent ici dans la ligne de commande d'un processus du conteneur :
  # acceptable pour un labo qui ne sort pas du poste, inacceptable ailleurs (un /proc/<pid>/cmdline
  # est lisible par tout le conteneur). En production, les credentials s'amorcent une fois, hors
  # du demarrage, et le fichier de mots de passe vient d'un gestionnaire de secrets.
  /opt/kafka/bin/kafka-storage.sh format \
    --cluster-id "$CLUSTER_ID" \
    --config "$CONFIG" \
    --add-scram "SCRAM-SHA-512=[name=admin,password=${KAFKA_ADMIN_PASSWORD}]" \
    --add-scram "SCRAM-SHA-512=[name=eda-app,password=${KAFKA_APP_PASSWORD}]"
else
  echo "===> Stockage deja formate : les credentials SCRAM sont dans les metadonnees existantes"
  echo "     (changer un mot de passe demande donc kafka-configs --alter, ou un volume neuf)"
fi

echo "===> Demarrage du broker"
exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
