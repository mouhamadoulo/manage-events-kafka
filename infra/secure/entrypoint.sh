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
  #
  # UNE IDENTITE PAR SERVICE (P12-T5). eda-app reste, pour que le profil de P12-T4 continue de
  # fonctionner tel quel, mais il n'a plus aucune ACL : un client qui s'en sert s'authentifie et
  # se fait refuser chaque operation — ce qui est la meilleure demonstration de la difference
  # entre authentification et autorisation.
  declare -a SCRAM=("--add-scram" "SCRAM-SHA-512=[name=admin,password=${KAFKA_ADMIN_PASSWORD}]")
  SCRAM+=("--add-scram" "SCRAM-SHA-512=[name=eda-app,password=${KAFKA_APP_PASSWORD}]")
  for service in order-service payment-service inventory-service \
                 shipping-service notification-service analytics-service; do
    SCRAM+=("--add-scram" "SCRAM-SHA-512=[name=${service},password=${KAFKA_APP_PASSWORD}]")
  done

  /opt/kafka/bin/kafka-storage.sh format \
    --cluster-id "$CLUSTER_ID" \
    --config "$CONFIG" \
    "${SCRAM[@]}"
else
  echo "===> Stockage deja formate : les credentials SCRAM sont dans les metadonnees existantes"
  echo "     Changer la LISTE des comptes demande donc un volume neuf :"
  echo "       docker compose -f infra/docker-compose.yml --profile secure down -v kafka-secure"
  echo "     (changer un seul mot de passe se fait a chaud par kafka-configs --alter)"
fi

#
# Depuis P12-T5 le listener du controleur est en mTLS, donc le healthcheck ne peut plus le sonder
# en clair. Le symptome d'un client en clair sur un port TLS merite d'etre connu : l'admin client
# lit l'en-tete de l'enregistrement TLS comme une taille de reponse Kafka et tente d'allouer ce
# nombre d'octets — `OutOfMemoryError: Java heap space`, qui ne nomme ni TLS ni le port.
#
# WHY un fichier et non des credentials : le controleur s'authentifie par CERTIFICAT, donc la
# sonde reutilise les magasins deja montes et n'introduit aucun secret de plus.
CLIENT=/tmp/controller-client.properties
cat > "$CLIENT" <<PROPS
security.protocol=SSL
ssl.keystore.location=/etc/kafka/secrets/kafka.keystore.p12
ssl.keystore.password=${KAFKA_SSL_PASSWORD}
ssl.key.password=${KAFKA_SSL_PASSWORD}
ssl.keystore.type=PKCS12
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.p12
ssl.truststore.password=${KAFKA_SSL_PASSWORD}
ssl.truststore.type=PKCS12
PROPS
chmod 600 "$CLIENT"

echo "===> Demarrage du broker"
exec /opt/kafka/bin/kafka-server-start.sh "$CONFIG"
