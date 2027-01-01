# Certificats du profil securise (P12-T4). LABORATOIRE UNIQUEMENT.
#
# Equivalent PowerShell de generate-certs.sh. Les deux doivent rester d'accord : §3 de CLAUDE.md
# fait lancer les commandes en PowerShell, et P12-T2 a montre qu'un script non lance est celui qui
# diverge en silence (shop.fraud.events.v1 avait manque a create-topics.ps1 pendant cinq taches).
#
# Une autorite auto-signee, un certificat serveur signe par elle, un magasin de confiance qui ne
# contient que cette autorite. Rien de ce que ce script produit n'est commite (cf. .gitignore), et
# les mots de passe par defaut sont des mots de passe de labo, visibles dans ce fichier et dans le
# compose. Ce profil ne sort pas du poste.
$ErrorActionPreference = "Stop"

$ici = Split-Path -Parent $MyInvocation.MyCommand.Path
$sortie = Join-Path $ici "certs"

$motDePasse = if ($env:TLS_PASSWORD) { $env:TLS_PASSWORD } else { "labo-kafka-tls" }
$validite = if ($env:TLS_VALIDITY_DAYS) { $env:TLS_VALIDITY_DAYS } else { "825" }

if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME "bin\keytool.exe"))) {
    $keytool = Join-Path $env:JAVA_HOME "bin\keytool.exe"
} else {
    $keytool = "keytool"
}

# Les noms sous lesquels le broker est joint. Un SAN manquant ne se voit qu'a la poignee de main,
# et le message parle d'un nom d'hote qui ne correspond pas — jamais du certificat.
#   localhost     : les services Spring, lances sur l'hote, via le listener EXTERNAL
#   kafka-secure  : schema-registry et kafka-ui, depuis le reseau Docker
#   127.0.0.1     : un client qui compose l'adresse plutot que le nom
$san = "dns:localhost,dns:kafka-secure,ip:127.0.0.1"

Write-Output "=== certificats du profil securise ==="
Write-Output "    sortie   : $sortie"
Write-Output "    validite : $validite jours"
Write-Output "    keytool  : $keytool"

if (Test-Path $sortie) { Remove-Item -Recurse -Force $sortie }
New-Item -ItemType Directory -Force $sortie | Out-Null
Push-Location $sortie
try {
    # Les outils natifs ecrivent des avertissements sur stderr en fonctionnement normal ; sous
    # $ErrorActionPreference = "Stop", PowerShell 5.1 en ferait des ErrorRecord et arreterait le
    # script (CLAUDE.md §5).
    $ErrorActionPreference = "Continue"

    Write-Output "--- 1/5 autorite de certification du labo"
    & $keytool -genkeypair -alias ca `
        -dname "CN=eda-labo-ca,OU=labo,O=manage-events-kafka,C=FR" `
        -keyalg RSA -keysize 2048 -validity $validite `
        -ext "bc:c=ca:true,pathlen:0" `
        -keystore ca.p12 -storetype PKCS12 `
        -storepass $motDePasse -keypass $motDePasse | Out-Null

    & $keytool -exportcert -alias ca -rfc -file ca.crt `
        -keystore ca.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null

    Write-Output "--- 2/5 magasin de confiance (l'autorite, et rien d'autre)"
    & $keytool -importcert -alias ca -file ca.crt -noprompt `
        -keystore kafka.truststore.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null

    Write-Output "--- 3/5 paire de cles du broker"
    & $keytool -genkeypair -alias kafka `
        -dname "CN=localhost,OU=labo,O=manage-events-kafka,C=FR" `
        -keyalg RSA -keysize 2048 -validity $validite `
        -keystore kafka.keystore.p12 -storetype PKCS12 `
        -storepass $motDePasse -keypass $motDePasse | Out-Null

    Write-Output "--- 4/5 signature par l'autorite, avec les SAN"
    & $keytool -certreq -alias kafka -file kafka.csr `
        -keystore kafka.keystore.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null

    & $keytool -gencert -alias ca -infile kafka.csr -outfile kafka.crt -rfc `
        -validity $validite `
        -ext "SAN=$san" -ext "eku=serverAuth,clientAuth" `
        -keystore ca.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null

    Write-Output "--- 5/5 chaine complete dans le magasin du broker"
    # L'ORDRE compte : l'autorite d'abord, sinon l'import du certificat serveur echoue sur
    # « Failed to establish chain from reply » — le message designe la reponse, pas le magasin.
    & $keytool -importcert -alias ca -file ca.crt -noprompt `
        -keystore kafka.keystore.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null
    & $keytool -importcert -alias kafka -file kafka.crt -noprompt `
        -keystore kafka.keystore.p12 -storetype PKCS12 -storepass $motDePasse | Out-Null

    Remove-Item -Force kafka.csr -ErrorAction SilentlyContinue

    Write-Output ""
    Write-Output "=== contenu ==="
    Get-ChildItem -Name

    Write-Output ""
    Write-Output "=== SAN du certificat du broker ==="
    # Deux pieges en une ligne.
    # (1) keytool TRADUIT sa sortie, donc un filtre sur « SubjectAlternativeName » ne trouve RIEN
    #     sur un poste francais, sans que rien ne soit faux pour autant.
    # (2) Les guillemets autour de -J-Duser.language=en ne sont pas decoratifs : sans eux,
    #     PowerShell 5.1 decoupe l'argument et keytool recoit « .language=en », repond « Option
    #     non admise » et affiche son aide — donc une sortie longue et plausible, ou l'on cherche
    #     l'erreur partout sauf dans le decoupage des arguments.
    & $keytool "-J-Duser.language=en" -list -v -alias kafka `
        -keystore kafka.keystore.p12 -storetype PKCS12 -storepass $motDePasse |
        Select-String -Pattern "DNSName|IPAddress" | ForEach-Object { $_.Line.Trim() }
}
finally {
    Pop-Location
}
