# Radiant Toolbox

Runs one maintenance command, picked from the **command** param. Fill in **args** for that
command, hit trigger.

| Command | What it does | Runs where |
|:--|:--|:--|
| **create-tenant** | Onboards a tenant across Postgres, StarRocks and Ranger | Toolbox image |
| **create-user** | Provisions a user across Keycloak, Postgres, Ranger and StarRocks | Toolbox image |
| **update-user** | Adds grants to an existing Keycloak user, without touching Keycloak | Toolbox image |
| **refresh-tenants** | Re-applies StarRocks views and Ranger masking policies | Toolbox image |
| **convert-panel-filters** | Converts the gene panel filters of saved filters and preferences from names to codes | Toolbox image |
| **check-lock** | Reports, and optionally clears, the import mutex | This DAG |

The image-backed commands launch a one-off ECS task or K8s pod from the radiant-portal
backend's toolbox image (radiant-portal/backend/toolbox.Dockerfile). **check-lock** touches
neither — it is a plain S3 read and an optional delete, run inside this DAG.

The flag tables below are what each command's own --help would print.

### How a run flows

1. **generate_user_password** — mints a fresh password, but only when **command** is
   create-user. Otherwise it returns nothing.
2. **select_execution_path** — branches on **command**:
   - **check-lock** goes to **check_import_lock** and stops there. No container, no image.
   - The others go to **resolve_toolbox_command**, which picks the image binary (update-user
     runs create-user) and checks the args, then resolve their env vars and run the command on
     ECS or K8s.

---

## create-tenant

| Flag | Type | Required | Effect |
|:--|:--|:--|:--|
| **-code** | string | Yes | Tenant code. A lowercase letter, then lowercase letters, digits or underscores |
| **-name** | string | Yes | Tenant display name |
| **-dry-run** | switch | No | Print the plan without applying anything |

Idempotent — re-running converges rather than duplicating. See
radiant-portal/backend/cmd/create-tenant/README.md.

**args**: "-code", "demo", "-name", "Demo Hospital" — add "-dry-run" to preview first.

---

## create-user

| Flag | Type | Required | Effect |
|:--|:--|:--|:--|
| **-email** | string | One of the two | User email. Both the primary key and the Keycloak username |
| **-sub** | string | One of the two | An existing Keycloak sub (user_id). Skips Keycloak; provisions Postgres, Ranger and StarRocks only |
| **-first** | string | No | First name |
| **-last** | string | No | Last name |
| **-grant** | string, repeatable | No | A tenant:org:role grant |

Keyed on the Keycloak sub. See radiant-portal/backend/cmd/create-user/main.go.

**args**: "-email", "user@example.org", "-first", "Carol", "-last", "Demo", "-grant",
"demo:\*:geneticist" — repeat -grant once per grant.

> Do not pass the CLI's own **-p** (prompt-for-password) flag. This DAG always sets
> USER_PASSWORD, and -p is ignored whenever that variable is set. See **Credentials** below.

---

## update-user

Runs the image's **create-user** binary in its -sub mode: Keycloak is skipped entirely, and
only Postgres, Ranger and StarRocks are (re)applied. The account keeps its password, names and
required actions. Use it to change the permissions of any user that already exists in Keycloak,
including a Keycloak client's service-account user (e.g. airflow), which has no email and whose
secret must not change.

| Flag | Type | Required | Effect |
|:--|:--|:--|:--|
| **-sub** | string | Yes | The user's Keycloak id. For a client, the id of its service-account user |
| **-grant** | string, repeatable | No | A tenant:org:role grant |
| **-email** | string | No | Stored in Postgres only. Keeps the current value if omitted |
| **-first** | string | No | Stored in Postgres only. Keeps the current value if omitted |
| **-last** | string | No | Stored in Postgres only. Keeps the current value if omitted |

The run fails on **resolve_toolbox_command** if -sub is missing, before any container starts.
No password is generated.

Grants are additive: re-running with fewer grants does not revoke the others.

**args**: "-sub", "6f9619ff-8b86-d011-b42d-00c04fc964ff", "-grant", "demo:\*:geneticist"

> Why not create-user with -email? For an email that already exists in Keycloak, create-user
> overwrites that user's names and required actions, and resets its password to the one this
> DAG generates.

---

## refresh-tenants

| Flag | Type | Required | Effect |
|:--|:--|:--|:--|
| **-code** | string | No | Tenant code to refresh. Refreshes every tenant if omitted |

The break-glass command after a schema or Ranger policy change. See
radiant-portal/backend/cmd/refresh-tenants/README.md.

**args**: "-code", "demo" — or nothing at all to refresh every tenant.

---

## convert-panel-filters

| Flag | Type | Required | Effect |
|:--|:--|:--|:--|
| **-dry-run** | switch | No | Report the conversions without writing anything |

One-off, for the deploy that moves the « My Network » gene panel filter from panel names to
panel codes. Rewrites the **tenant\_gene\_panel** values of the saved filters and of the user
preferences. Run it after **refresh-tenants**, and again the next day. See
radiant-portal/backend/cmd/convert-panel-filters/README.md.

The report is in the **run_toolbox_command** log, and the run stays green whatever it holds: a
summary line at warning level means **unmapped** values (no panel, or several, kept as they are)
or **skipped** filters (saved by a user during the run, converted by the next run).

> Only toolbox images built from the portal release with RAD-516 have this command. Check the
> deployment's toolbox image first: with an older one, the run fails at container start.

**args**: "-dry-run" first, check the report, then nothing at all to write.

---

## check-lock

| args | Effect |
|:--|:--|
| *none* | Report the lock's holder and age. No side effect |
| **-delete-if-expired** | Also delete it, but only once it is held **and** past its 6h TTL |
| **-force-delete** | Delete it whatever its age, and whoever holds it |

Reports the **import_mutex** lock's holder and age. Both **radiant-import-part** and the
re-annotation DAG take this lock to keep from writing to StarRocks at the same time, so an
abandoned lock is cleared by a deliberate operator decision, never automatically. Design:
design/SJRA-1811-opendatalake-integration.md, section 4.

**Run with no args first.** The report is what tells you which flag, if either, is the right
one:

- **Held, inside its TTL** — a run is probably still working. -delete-if-expired will not
  touch it. Only -force-delete can, and only once you know better.
- **Held, past its TTL** — the usual abandoned-lock case. -delete-if-expired clears it.
- **Not held** — nothing to do; neither flag has any effect.

> **-force-delete is the only flag that can clear a lock a live run still holds.** That is
> exactly why it is separate from -delete-if-expired rather than an extension of it.
> Releasing the mutex out from under a running import or re-annotation lets the next import
> write to StarRocks and Iceberg alongside it — the thing the lock exists to prevent.
> Confirm the reported holder's DAG run really has finished.

The normal reason to reach for it is a holder that died without releasing — a killed worker,
a cleared task — where waiting out the remaining TTL is not worth it.

---

## Params

| Param | Contents |
|:--|:--|
| **command** | Which of the commands above to run |
| **args** | CLI flags for that command, per the tables above |
| **env_vars** | Plain, non-secret container env vars: a list of objects with a name and a value. Ignored by check-lock |

> The **env_vars** values are stored as-is in the DAG run's history — never put a secret
> there. There is no secret-injection param by design; see below.

---

## Credentials

Credentials are not passed through DAG params at all. The container reads them the same way
the radiant-portal API does, supplied by the deployment:

| Platform | Source | Set by |
|:--|:--|:--|
| K8s | A K8s secret | **RADIANT_TOOLBOX_OPERATOR_SECRET_NAME**, default radiant-toolbox-secret |
| AWS | Secrets Manager entries in the ECS task definition | **RADIANT_TOOLBOX_TASK_DEFINITION** |

That covers the DB and PG variables for StarRocks and Postgres,
**RANGER_ADMIN_PASSWORD**, **KEYCLOAK_ADMIN_CLIENT_SECRET** and the rest — see
radiant-portal-deployment/deployment/terraform/app/toolbox.tf for the exact set. A one-off
change means updating that secret or task definition directly, then triggering the DAG.

**USER_PASSWORD** is the one exception. It is a fresh value every run — the password
assigned to the new user — not a fixed deployment credential, so it cannot be baked in:

1. Whenever **command** is create-user, this DAG generates a random one.
2. It is logged on the **generate_user_password** task. Copy it from there.
3. Share it with the user out-of-band, and have them change it on first login.

For an already-existing Keycloak user, use **update-user** instead: no password is generated,
and Keycloak is not touched.
