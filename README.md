# morning-check-semarchy

Azure Functions (Java 17, Linux) qui surveillent le Customer Data Hub ELIS (Semarchy xDM sur PostgreSQL).

| Fonction | Déclencheur | Rôle |
|---|---|---|
| `MorningCheckSemarchy` | Timer `0 30 7 * * *` | Mail quotidien « Morning Pulse » : incidents actifs, synthèse 24 h (dont taux de rapprochement et suggestions de fusion en attente), tendances 7 et 30 jours, tableaux techniques. Objet `[OK]` ou `[ALERT]`. |
| `SemarchyAlertMonitoring` | Timer toutes les 5 min | Mail d'alerte uniquement en cas d'anomalie, entre 7 h et 22 h (Paris), hors week-end. |

## Paramètres (App Settings)

| Paramètre | Défaut | Utilisé par | Description |
|---|---|---|---|
| `ENV_NAME` | `DEV` | les deux | Nom d'environnement affiché dans le mail. |
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASS` | port `5432` | les deux | Connexion PostgreSQL (`sslmode=require`). |
| `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASS`, `MAIL_FROM`, `MAIL_TO` | port `587` | les deux | Envoi du mail (STARTTLS). |
| `MONITORING_TIMEZONE` | `Europe/Paris` | les deux | Fuseau utilisé pour le test week-end et l'heure affichée. |
| `SKIP_WEEKEND` | `true` | les deux | Pas d'exécution le samedi et le dimanche. |
| `ENGINE_STOPPED_HOURS` | `8` | Morning Check | Alerte si aucun batch depuis ce nombre d'heures. |
| `RUNNING_JOB_MAX_MINUTES` | `30` | Monitoring | Alerte si un job est RUNNING depuis plus de N minutes (mesuré depuis `job_start_date`). |
| `RUNNING_JOB_EXCLUDED` | `Migration,NextBI,BVD,DNB_Batch` | Monitoring | Fragments de nom de job (séparés par des virgules, sans tenir compte de la casse) exclus de l'alerte RUNNING trop long : jobs de migration et batchs fournisseurs, longs par nature. Vide = aucun job exclu. |
| `STUCK_MINUTES` | `60` | Morning Check | Alerte si un job est RUNNING / PENDING depuis plus de N minutes (mesuré depuis `job_start_date`). |
| `STATEMENT_TIMEOUT_SECONDS` | `120` | Morning Check | `statement_timeout` PostgreSQL de la session. |
| `DETAIL_MAX_ROWS` | `30` | Morning Check | Nombre maximum de lignes par tableau dans le mail. |

Le Morning Check ouvre **une seule connexion** par exécution, en lecture seule, visible dans
`pg_stat_activity` sous `application_name = 'MorningCheck'`.

## Fuseau horaire du déclencheur

Les expressions CRON des timers sont évaluées en **UTC** par défaut :
`0 30 7 * * *` part donc à 08:30 à Paris en hiver et à 09:30 en été.

Pour qu'il parte à 07:30 heure de Paris toute l'année, ajouter l'App Setting :

```
WEBSITE_TIME_ZONE = Europe/Paris
```

Points d'attention :
- Sur Linux, `WEBSITE_TIME_ZONE` n'est pris en compte que sur les plans **Premium** et **Dedicated
  (App Service)**, pas sur le plan Consumption. Sur Windows, la valeur serait `Romance Standard Time`.
- Le paramètre s'applique à toute la Function App : l'horaire réel du Morning Check change
  (07:30 Paris au lieu de 08:30/09:30). Le monitoring toutes les 5 min n'est pas affecté.
- `MONITORING_TIMEZONE` reste nécessaire : il sert au code (week-end, heure affichée), pas au CRON.

## Index recommandés

`sql/morning_check_indexes.sql` contient les index BRIN / btree qui évitent les full scans des
requêtes du Morning Check. À lancer manuellement (STG d'abord), en lisant les précautions en tête
du script.

## Indicateurs de rapprochement

- **Taux de rapprochement** : part des masters créés (`MD_ACCOUNT.b_credate`) rattachés à un golden
  qui existait déjà avant eux (`GD_ACCOUNT.b_credate < MD_ACCOUNT.b_credate`, jointure sur `account_id`).
  Un master qui crée son propre golden n'est pas compté comme rapproché.
- **Suggestions de fusion en attente** : nombre de goldens avec `b_hassuggmerge = true` (état actuel),
  c'est-à-dire les fusions proposées par les règles sous le seuil de fusion automatique et pas encore décidées.
