<#
.SYNOPSIS
    Frappe un jeton JWT HS256 pour l'API du laboratoire (P12-T8).

.DESCRIPTION
    Il n'y a pas de serveur d'autorisation dans ce depot, et c'est assume : HS256 signe et verifie
    avec le MEME secret, donc ce script suffit a fabriquer un jeton que les services acceptent.

    Le prix est explicite et il faut le lire : QUI PEUT VERIFIER PEUT SIGNER. Ce secret est donc
    une cle d'administration, pas une cle publique.

    Depuis le 2027-01-01 il n'est plus ecrit dans le code : il est tire au hasard PAR POSTE au
    premier demarrage d'un service, dans infra/secure/jwt-secret, que git ignore. Ce script lit ce
    meme fichier. Plus rien de publie dans ce depot ne permet donc de signer un jeton admin pour un
    autre poste — mais quiconque peut LIRE ce fichier le peut, et les six services le partagent.
    C'est acceptable tant qu'ils n'ecoutent que sur 127.0.0.1 (CLAUDE.md §1), et le service REFUSE
    de demarrer avec ce secret si `server.address` s'en ecarte.

    Le fichier n'existe pas tant qu'aucun service n'a demarre : c'est normal, et ce script le dit
    plutot que de frapper un jeton avec une cle inventee, que les services rejetteraient en 401.

    UN SEUL script, et pas un .sh a cote : le depot a deja paye deux declarations paralleles qui
    divergent (shop.fraud.events.v1, absent du .ps1 pendant cinq taches). §3 lance les commandes
    en PowerShell, donc c'est la qu'il vit.

.PARAMETER Subject
    Le sujet du jeton. C'est lui qui devient le customerId de la commande : POST /orders ne lit
    plus cette identite dans le corps.

.PARAMETER Roles
    Les roles. `/admin/**` exige `admin` ; tout le reste se contente d'un jeton valide.

.EXAMPLE
    $jeton = ./infra/secure/mint-token.ps1 -Subject customer-7
    Invoke-RestMethod http://localhost:8091/orders -Method Post -Headers @{ Authorization = "Bearer $jeton" } -ContentType 'application/json' -Body '{"lines":[{"sku":"SKU-1","quantity":2}],"currency":"EUR"}'

.EXAMPLE
    $admin = ./infra/secure/mint-token.ps1 -Subject operateur-1 -Roles admin
    Invoke-RestMethod http://localhost:8091/admin/outbox/quarantined -Headers @{ Authorization = "Bearer $admin" }
#>
[CmdletBinding()]
param(
    [string] $Subject = 'customer-7',
    [string[]] $Roles = @('customer'),
    [int] $Minutes = 60,
    [string] $Secret
)

$ErrorActionPreference = 'Stop'

if (-not $Secret) {
    # Le nom de la variable est DERIVE de la propriete Spring (eda.security.jwt.secret), parce que
    # les deux ont deja diverge une fois : le script lisait EDA_JWT_SECRET, que personne ne lit
    # cote service, donc un operateur qui la posait faisait signer ici avec un secret que le
    # service ne verifiait pas — tous les jetons en 401 (corrige en P12-T8).
    if ($env:EDA_SECURITY_JWT_SECRET) {
        $Secret = $env:EDA_SECURITY_JWT_SECRET
    }
    else {
        # Frere du script, et non un chemin remonte : le fichier vit a cote des certificats du
        # profil securise, ignores par git pour la meme raison.
        $fichier = Join-Path $PSScriptRoot 'jwt-secret'
        if (-not (Test-Path -LiteralPath $fichier -PathType Leaf)) {
            throw ("Aucun secret JWT : ni `$env:EDA_SECURITY_JWT_SECRET, ni $fichier. " +
                   "Ce fichier est tire au hasard au premier demarrage d'un service " +
                   "(./mvnw -pl order-service spring-boot:run -Dspring-boot.run.profiles=lab), " +
                   "et il n'y a deliberement plus de cle par defaut : en inventer une ferait " +
                   "frapper des jetons que les services rejetteraient en 401.")
        }
        # -Encoding UTF8 explicite : Get-Content lit sinon dans la page de code ANSI (§5). La cle
        # est en base64url, donc en pratique identique, mais l'habitude est moins chere que le
        # diagnostic. .Trim() pour s'accorder au .strip() du lecteur Java.
        $Secret = (Get-Content -LiteralPath $fichier -Raw -Encoding UTF8).Trim()
        if (-not $Secret) {
            throw "$fichier existe mais est vide : le supprimer pour en tirer un neuf."
        }
    }
}

function ConvertTo-Base64Url {
    param([byte[]] $Bytes)
    [Convert]::ToBase64String($Bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
}

function ConvertTo-JsonEscaped {
    param([string] $Value)
    # A la main, et pas par ConvertTo-Json : en PS 5.1 celui-ci se bloque indefiniment sur une
    # chaine un peu longue imbriquee dans un objet (piege consigne en §5). Ici les valeurs sont
    # courtes, mais l'habitude est moins chere que le diagnostic.
    $Value.Replace('\', '\\').Replace('"', '\"').Replace("`r", '').Replace("`n", '')
}

if ([Text.Encoding]::UTF8.GetByteCount($Secret) -lt 32) {
    throw "le secret fait moins de 32 octets : HS256 exige 256 bits, et Nimbus refuserait le jeton"
}

$maintenant = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$rolesJson = ($Roles | ForEach-Object { '"' + (ConvertTo-JsonEscaped $_) + '"' }) -join ','

$entete = '{"alg":"HS256","typ":"JWT"}'
$charge = '{"sub":"' + (ConvertTo-JsonEscaped $Subject) + '","roles":[' + $rolesJson + '],"iat":' + $maintenant + ',"exp":' + ($maintenant + ($Minutes * 60)) + '}'

$e = ConvertTo-Base64Url ([Text.Encoding]::UTF8.GetBytes($entete))
$c = ConvertTo-Base64Url ([Text.Encoding]::UTF8.GetBytes($charge))

$hmac = [Security.Cryptography.HMACSHA256]::new([Text.Encoding]::UTF8.GetBytes($Secret))
try {
    $signature = ConvertTo-Base64Url $hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes("$e.$c"))
}
finally {
    $hmac.Dispose()
}

Write-Verbose "sujet=$Subject roles=$($Roles -join ',') expire dans $Minutes min"
"$e.$c.$signature"
