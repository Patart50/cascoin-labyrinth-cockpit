# 🧀 Cascoin — Cockpit Labyrinthe Live

Tableau de bord local et temps réel pour suivre le **minage Labyrinthe** de **Cascoin Core v3.3+** : souris actives et en maturation, lots BCT, chances de trouver un bloc, état du wallet et console `debug.log`.

Un petit proxy Python (bibliothèque standard uniquement) interroge le nœud en RPC, lit `debug.log`, et sert l'interface sur `http://127.0.0.1:8067`.

---

## Fonctionnalités

- **Labyrinthe animé** : souris actives qui circulent, souris en maturation dans la zone d'entrée, onde radar à chaque nouveau bloc, explosion dorée quand ton nœud trouve un bloc.
- **KPI** : souris actives / en maturation, prochaine activation et prochaine expiration, solde, récompenses, blocs trouvés.
- **Chance sur 14 jours et délai moyen**, calculés **lot par lot** : un lot qui expire bientôt ou qui n'est pas encore mature n'est compté que pour sa période active réelle.
- **Global Index** du réseau (souris matures × coût d'une souris / cheese pot).
- **Suivi des lots BCT** : statut, temps restant, barre de progression, coût, blocs trouvés, récompenses.
- **État du wallet** : non chiffré, déverrouillé (complet), **déverrouillé (Labyrinthe)** via `walletpassphrase_labyrinth_rialto`, ou verrouillé.
- **Console `debug.log`** filtrée (UpdateTip, BusyMice, Labyrinth, erreurs…) avec temps de scan et nombre de threads.
- **Mode dégradé** : si le RPC tombe, le cockpit continue avec les données de `debug.log`. Un badge signale les données périmées.
- **Redis optionnel** : le payload est publié dans la clé `cascoin:labyrinth:live` (TTL 30 s).

## Prérequis

- **Cascoin Core v3.3.0.0** ou plus récent, avec le serveur RPC activé
- **Python 3.8+** (aucune dépendance obligatoire)
- *(optionnel)* `redis` pour Python et un serveur Redis local : `pip install redis`

## Installation

```bash
git clone https://github.com/Patart50/cascoin-labyrinth-cockpit.git
cd cascoin-labyrinth-cockpit
```

### Configuration du nœud

Dans `~/.cascoin/cascoin.conf` :

```ini
server=1
rpcuser=ton_utilisateur
rpcpassword=un_mot_de_passe_solide
# rpcport=62457        # port par défaut
```

Sans `rpcuser` / `rpcpassword`, le proxy utilise automatiquement le fichier `~/.cascoin/.cookie` créé par le nœud.

Tu peux aussi passer les paramètres par variables d'environnement :

| Variable | Défaut |
|---|---|
| `CAS_RPC_USER` | — |
| `CAS_RPC_PASS` | — |
| `CAS_RPC_HOST` | `127.0.0.1` |
| `CAS_RPC_PORT` | `62457` |

Les valeurs de `cascoin.conf` sont prioritaires sur les variables d'environnement.

## Lancement

```bash
python3 cascoin_labyrinth_proxy.py
```

Puis ouvre **http://127.0.0.1:8067** dans ton navigateur.

`index.html` peut aussi être ouvert directement en `file://` : il interroge alors `http://127.0.0.1:8067` (le proxy doit tourner).

### Service systemd (optionnel)

```ini
# ~/.config/systemd/user/cascoin-cockpit.service
[Unit]
Description=Cascoin Labyrinth Cockpit
After=network.target

[Service]
ExecStart=/usr/bin/python3 %h/cascoin-labyrinth-cockpit/cascoin_labyrinth_proxy.py
Restart=on-failure

[Install]
WantedBy=default.target
```

```bash
systemctl --user daemon-reload
systemctl --user enable --now cascoin-cockpit
```

## Déverrouiller le wallet pour le Labyrinthe

Pour miner avec un wallet chiffré sans l'ouvrir complètement :

```
walletpassphrase_labyrinth_rialto "ta passphrase"
```

Le cockpit affiche alors **« Wallet : Déverrouillé (Labyrinthe) »**.

## Paramètres

En tête de `cascoin_labyrinth_proxy.py` :

| Constante | Valeur | Rôle |
|---|---|---|
| `PORT` | `8067` | Port HTTP du cockpit |
| `POLL_INTERVAL_SEC` | `4.0` | Fréquence de collecte |
| `NET_LAB_INTERVAL_SEC` | `20.0` | Cache des stats réseau |
| `BLOCK_SECONDS` | `75` | Temps de bloc |
| `MATURATION_BLOCKS_REF` | `1152` | Durée de maturation d'une souris |
| `ACTIVE_LIFESPAN_BLOCKS_REF` | `16128` | Durée de vie active d'une souris |
| `LABYRINTH_SHARE` | `0.75` | Part des blocs Labyrinthe (75 % Labyrinthe / 25 % PoW) |
| `ALLOWED_HOSTS` | `127.0.0.1:8067`, `localhost:8067` | Hôtes acceptés |

### Méthode de calcul des chances

Pour chaque lot, on compte les blocs Labyrinthe où il sera actif dans les 14 prochains jours. On somme `souris × blocs actifs`, puis on divise par le nombre de souris matures du réseau. On obtient λ, le nombre de blocs attendus sur la période, et **P(≥ 1 bloc) = 1 − e^(−λ)**.

C'est une estimation : elle suppose que la population de souris du réseau reste constante. Le champ « Réseau » peut être modifié à la main pour simuler un autre scénario ; vide-le pour revenir à la valeur du nœud.

## API

`GET /api/live` renvoie l'état complet en JSON : hauteur, pairs, solde, état du wallet, souris actives/immatures, lots BCT, stats réseau, Global Index, logs filtrés, constantes de calcul et horodatage de collecte.

## Sécurité

- Le serveur écoute **uniquement sur `127.0.0.1`**.
- Pas de CORS ouvert : aucun site tiers ne peut lire `/api/live` depuis ton navigateur (seule exception : la page ouverte en `file://`).
- L'en-tête `Host` est vérifié pour bloquer le DNS rebinding.
- Pour un accès à distance, passe par un tunnel SSH (`ssh -L 8067:127.0.0.1:8067 ...`) plutôt que d'exposer le port.

⚠️ L'API expose ton solde, tes adresses et tes txids : ne l'ouvre pas sur un réseau public.

## Dépannage

| Symptôme | Cause probable |
|---|---|
| « Proxy 8067 injoignable » | Le script Python ne tourne pas |
| « Logs seuls (RPC off) » | Nœud arrêté, `server=1` absent ou identifiants incorrects (survole le badge pour voir l'erreur) |
| « Données périmées » | La collecte est bloquée : regarde la sortie du script |
| HTTP 403 « Host refusé » | Accès via une autre adresse : ajoute-la dans `ALLOWED_HOSTS` |
| « Wallet : VERROUILLÉ » | Lance `walletpassphrase_labyrinth_rialto` |

## Licence

[MIT](LICENSE) — sans garantie. Ce projet n'est pas affilié à l'équipe Cascoin.
