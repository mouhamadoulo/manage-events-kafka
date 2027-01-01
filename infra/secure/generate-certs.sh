#!/usr/bin/env bash
# Certificats du profil securise (P12-T4). LABORATOIRE UNIQUEMENT.
#
# Une autorite auto-signee, un certificat serveur signe par elle, un magasin de confiance qui ne
# contient que cette autorite. Tout est regenerable : rien de ce que ce script produit n'est
# commite (cf. .gitignore), et les mots de passe par defaut sont des mots de passe de labo,
# visibles dans ce fichier et dans le compose. Ce profil ne sort pas du poste.
#
# keytool SEUL suffit depuis Java 9 : -gencert signe une demande avec une cle du magasin, donc
# aucun openssl n'est necessaire — ce qui compte sur Windows, ou openssl n'est pas garanti.
set -euo pipefail

ICI="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SORTIE="$ICI/certs"

MOT_DE_PASSE="${TLS_PASSWORD:-labo-kafka-tls}"
VALIDITE_JOURS="${TLS_VALIDITY_DAYS:-825}"

if [ -n "${JAVA_HOME:-}" ] && [ -x "$JAVA_HOME/bin/keytool" ]; then
  KEYTOOL="$JAVA_HOME/bin/keytool"
else
  KEYTOOL="keytool"
fi

# Les noms sous lesquels le broker est joint. Un SAN manquant ne se voit qu'a la poignee de main,
# et le message parle d'un nom d'hote qui ne correspond pas — jamais du certificat.
#   localhost     : les services Spring, lances sur l'hote, via le listener EXTERNAL
#   kafka-secure  : schema-registry et kafka-ui, depuis le reseau Docker
#   127.0.0.1     : un client qui compose l'adresse plutot que le nom
SAN="dns:localhost,dns:kafka-secure,ip:127.0.0.1"

echo "=== certificats du profil securise ==="
echo "    sortie      : $SORTIE"
echo "    validite    : $VALIDITE_JOURS jours"
echo "    keytool     : $KEYTOOL"

rm -rf "$SORTIE"
mkdir -p "$SORTIE"
cd "$SORTIE"

echo "--- 1/5 autorite de certification du labo"
"$KEYTOOL" -genkeypair -alias ca \
  -dname "CN=eda-labo-ca,OU=labo,O=manage-events-kafka,C=FR" \
  -keyalg RSA -keysize 2048 -validity "$VALIDITE_JOURS" \
  -ext "bc:c=ca:true,pathlen:0" \
  -keystore ca.p12 -storetype PKCS12 \
  -storepass "$MOT_DE_PASSE" -keypass "$MOT_DE_PASSE" >/dev/null

"$KEYTOOL" -exportcert -alias ca -rfc -file ca.crt \
  -keystore ca.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null

echo "--- 2/5 magasin de confiance (l'autorite, et rien d'autre)"
"$KEYTOOL" -importcert -alias ca -file ca.crt -noprompt \
  -keystore kafka.truststore.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null

echo "--- 3/5 paire de cles du broker"
"$KEYTOOL" -genkeypair -alias kafka \
  -dname "CN=localhost,OU=labo,O=manage-events-kafka,C=FR" \
  -keyalg RSA -keysize 2048 -validity "$VALIDITE_JOURS" \
  -keystore kafka.keystore.p12 -storetype PKCS12 \
  -storepass "$MOT_DE_PASSE" -keypass "$MOT_DE_PASSE" >/dev/null

echo "--- 4/5 signature par l'autorite, avec les SAN"
"$KEYTOOL" -certreq -alias kafka -file kafka.csr \
  -keystore kafka.keystore.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null

"$KEYTOOL" -gencert -alias ca -infile kafka.csr -outfile kafka.crt -rfc \
  -validity "$VALIDITE_JOURS" \
  -ext "SAN=$SAN" -ext "eku=serverAuth,clientAuth" \
  -keystore ca.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null

echo "--- 5/5 chaine complete dans le magasin du broker"
# L'ORDRE compte : l'autorite d'abord, sinon l'import du certificat serveur echoue sur
# « Failed to establish chain from reply » — le message designe la reponse, pas le magasin.
"$KEYTOOL" -importcert -alias ca -file ca.crt -noprompt \
  -keystore kafka.keystore.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null
"$KEYTOOL" -importcert -alias kafka -file kafka.crt -noprompt \
  -keystore kafka.keystore.p12 -storetype PKCS12 -storepass "$MOT_DE_PASSE" >/dev/null

rm -f kafka.csr

echo
echo "=== contenu ==="
ls -1 "$SORTIE"
echo
echo "=== SAN du certificat du broker ==="
"$KEYTOOL" -list -v -alias kafka -keystore kafka.keystore.p12 -storetype PKCS12 \
  -storepass "$MOT_DE_PASSE" | grep -A3 "SubjectAlternativeName" || true
