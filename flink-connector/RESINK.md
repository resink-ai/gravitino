# Flink connector: what the resink fork changes

The fork's base is Apache Gravitino 1.3.1 (branch `resink`). The published 1.3.1 connector has no
Flink 2.x build, so the fork takes the connector from upstream `apache/gravitino` main (checked at
`9d082bb4`, not released yet) and adds a Flink 2.3 module. This file lists every difference from
upstream main, and which of them could be proposed upstream. The owner decides what is proposed.

## 1. Upstream's 2.x line, plus a `v2.3` module

| Change | Where |
| --- | --- |
| `flink-common` replaced by upstream main's | `flink-common/` |
| `v1.19` and `v1.20` replaced by upstream main's; `v1.18` removed (upstream dropped it, and upstream's `flink-common` no longer compiles against 1.18) | `v1.19/`, `v1.20/`, `settings.gradle.kts` |
| New `v2.3` module: a copy of upstream's `v2.2` with classes renamed `*Flink23`, Flink 2.3.0, `iceberg-flink-runtime-2.3` 1.12.0, `paimon-flink-2.2` 1.4.1 (no Paimon build for Flink 2.3 exists yet), JDBC connector `4.1.0-2.2` | `v2.3/`, `gradle/libs.versions.toml` |

The GitHub workflows are left as on `resink`: `flink-integration-test-action.yml`,
`backend-integration-test-action.yml`, `trino-integration-test-action.yml` and
`trino-multi-version-test-action.yml` still name the removed `flink-1.18` module, and none of them
runs on the fork. Replace those references with `2.3` if the fork ever enables them.

Stubs for gaps between upstream main and the 1.3.1 server and client:

1. **The secrets API.** Upstream overlays plaintext from `SupportsSecrets#getSecrets()` and credential
   infos (`CredentialInfos`) on masked properties. Gravitino 1.3.1 has neither. In
   `utils/PropertyUtils`, `propertiesWithSecrets` and `propertiesWithSecretsAndCredentials` keep
   upstream's signatures and return a mutable copy of the properties; callers pass `null` instead
   of `entity::supportsSecrets`. Upstream tests of the overlay are removed (`TestPropertyUtils` now
   tests the stub; secret cases removed from `TestGravitinoCatalogStore`,
   `TestFlinkGenericTableUtil`, `TestGravitinoPaimonCatalog`, `TestPaimonPropertiesConverter`
   (DLF), and `FlinkJdbcMysqlCatalogIT` expects the hidden password to be absent, not masked).
2. **`COSTokenCredential`.** Not in 1.3.1. `GravitinoIcebergCatalog.PATH_SCOPED_TOKEN_PROVIDERS`
   omits it, and the `cos-token` case is removed from `TestGravitinoIcebergCatalog`.

Both stubs go away when the fork rebases onto a Gravitino release that has these APIs.

Test-only: Flink 2.3 moved `TableFactoryUtil.buildCatalogStoreFactoryContext` to `ApiFactoryUtil`.
Shared tests use `utils/CatalogStoreContexts` (test sources), which builds the same context and
compiles against every Flink version. **Upstreamable** when upstream adds a 2.3 module.

**Upstreamable:** the `v2.3` module itself, once upstream wants Flink 2.3.

## 2. `auth.type=jwt`

A pre-minted JWT sent as `Authorization: Bearer <jwt>`, with no token server
(`catalog/JwtTokenProvider`, wired in `GravitinoCatalogManager.buildJwtClient`):

```yaml
table.catalog-store.gravitino.gravitino.client.auth.type: jwt
table.catalog-store.gravitino.gravitino.client.jwt.tokenFile: /tokens/<user>.jwt   # read on every request
# or ...client.jwt.token: <jwt>   (inline; exactly one of the two)
```

The server verifies the token with its OAuth2 sign key, unchanged. The inline token never appears
in an error or a log: `GravitinoCatalogManager.toString()` and its "different configuration" error
now print the client config with passwords, tokens, credentials, secrets and request headers
replaced by `******` (this redaction also covers upstream's basic and OAuth2 settings).

Not covered: an Iceberg catalog with a REST backend gets the Gravitino auth through
`toRestAuthProperties`, which maps only `oauth2` and `basic`; a JWT is not passed on. The resink
stack's Iceberg uses JDBC.

**Upstreamable:** both the `jwt` auth type and the redaction.

## 3. A forbidden catalog counts as missing

With authorization on, Gravitino answers 403 for a catalog the caller may not use. When a session
opens, Flink asks the store for its own `default_catalog`; upstream maps only
`NoSuchCatalogException` to "absent", so every non-admin session fails to open.
`GravitinoCatalogStore.getCatalog` now also maps `ForbiddenException` to `Optional.empty()`, and
`contains` returns `false`. A user cannot tell "forbidden" from "missing".

**Upstreamable:** yes (upstream main has the same code).

## 4. One Gravitino client per catalog store, not per JVM

Upstream's `GravitinoCatalogManager` is a JVM singleton. A shared SQL Gateway opens one catalog
store per session in one JVM, so a second identity failed ("Creating GravitinoCatalogManager with
different configuration is not supported"), and closing one session closed the client of all the
others ("GravitinoCatalogManager has not created yet").

Now:

- `GravitinoCatalogStoreFactory.open` creates its own manager (`GravitinoCatalogManager.create`
  always makes a new one, with its own client and identity) and `close` closes only that one.
  Open managers are kept in a registry by a random id.
- `GravitinoCatalogStore.getCatalog` adds the internal option
  `gravitino.internal.catalog-manager-id` to the descriptors it builds, so a catalog is bound to the
  store (session) that loaded it. `BaseCatalog.catalogManager(options)` resolves it; the Iceberg
  factory's REST auth propagation uses the same lookup.
- The option is never stored in Gravitino (`storeCatalog` drops it) and never reaches a native
  catalog (`PropertyUtils.withoutInternalOptions` in the Iceberg factory and the Paimon and JDBC
  catalogs).
- A catalog without the option (Flink builds a `CREATE CATALOG` catalog from the user's options
  before the store sees it) uses `GravitinoCatalogManager.get()`, which now means "the only open
  manager". **Limitation:** with several stores open in one JVM, such a catalog fails with a clear
  error until it is loaded again from the store (for example in a new session). The resink platform
  creates catalogs through Gravitino's API, not with Flink `CREATE CATALOG`.

Tests: `TestGravitinoCatalogStoreIdentities` (two identities open at once; closing one session
while two others keep working; a catalog of a closed store fails clearly; the unbound fallback),
against `FakeGravitinoServer`, which answers per bearer token and returns 403 for catalogs not
granted.

**Upstreamable:** yes, the singleton is an upstream limitation for any multi-session gateway.

## 5. `fluss` pass-through

The fork's `fluss` provider (`catalogs/catalog-fluss`) appears in Flink as Fluss's own Flink
catalog, with no Gravitino wrapper; tables come from the Fluss coordinator as before.

- `fluss/FlussPropertiesConverter` keeps only `bootstrap.servers`, `client.security.protocol`,
  `client.security.sasl.mechanism`, `client.security.sasl.username`,
  `client.security.sasl.password.ref` and `resink.tenant`, with type `gravitino-fluss`.
- `fluss/GravitinoFlussCatalogFactory` (`gravitino-fluss`, provider `fluss`, SPI in `v2.3`)
  resolves the password when the Flink catalog is created and hands the options to Flink's
  `type=fluss` factory. So the catalog descriptor only ever holds the reference.
- The password rule is the provider's (`FlussSecrets`, `FlussIdentity`): with `resink.tenant`,
  the user is the tenant and the secret file is `fluss_<tenant>`; without it, the stored user and
  reference. The file is `<dir>/<ref>`, `dir` from `RESINK_SECRETS_DIR` (default
  `/run/secrets/resink`; the system property `resink.secrets.dir` overrides it, for tests). The
  reference must be a plain name; the error for a missing file names the reference and the option, never the value (`utils/ResinkSecrets`, shared with section 7). An inline
  password or JAAS config in the options is refused. The directory must be mounted into the Flink
  and SQL Gateway containers (stage 2A).
- Lake options (`iceberg.*` with a token) are out of scope: lake reads stay on today's per-session
  `CREATE CATALOG` path.

**Resink only** (the `fluss` provider and its secret rule are the fork's).

## 6. The `flink` provider and its connector catalog

A fourth catalog kind for Flink's own objects (connector tables, views). Server side:
`catalogs/catalog-flink`, provider `flink`; schemas, tables and views live in Gravitino's entity
store through core's managed operations (like the generic lakehouse catalog), and
`testConnection` is a no-op. `alterView` applies rename, property and replace changes.

Connector side: `flinkcatalog/` (`gravitino-flink`, SPI in `v2.3` as `*Flink23`). A table is:

| Flink | Gravitino |
| --- | --- |
| physical columns | columns (types, nullability, comments) |
| primary key | a `PRIMARY_KEY` index |
| options (`connector`, `topic`, ...) | properties, verbatim |
| watermark | `flink.watermark.rowtime`, `flink.watermark.expr` |
| computed column | `flink.computed.<col>` = expression |
| metadata column | `flink.metadata.<col>` = `<type>\|<key>\|<virtual>` |
| position of a computed or metadata column | `flink.position.<col>` (column order kept; without it, they come last) |
| partition keys | identity transforms |
| view | a Gravitino view, SQL in dialect `flink` (upstream `BaseCatalog` view support) |

`listTables` also returns views, as Flink's `Catalog#listTables` contract asks (`SHOW TABLES`
lists them). `ALTER VIEW ... AS` and `ALTER VIEW ... RENAME TO` go through upstream's
`BaseCatalog` to the provider's `alterView`. Statistics are answered as unknown. Not supported:
`ALTER TABLE` of a watermark, computed or metadata column, and comments on computed or metadata
columns.

Tests: `catalog-flink` `TestFlinkCatalogOperations` (H2 entity store); `v2.3`
`TestGravitinoFlinkCatalogFlink23` (Flink SQL round trips through an in-memory Gravitino
catalog), `TestResinkProviderMappingFlink23`.

**Resink only** for now. The provider and the mapping could be proposed upstream as a new catalog
kind, which is a larger discussion than the other items.

## 7. `lakehouse-paimon` on S3 through the catalog store

A Paimon catalog loaded from the store listed tables but could not read them:
`UnsupportedSchemeException: Could not find a file io implementation for scheme 's3'`. Three
changes, all in `paimon/`:

1. **S3 options stay in Paimon's options.** Upstream moves `s3.endpoint`, `s3.access-key` and
   `s3.secret-key` into the Hadoop configuration. That suits `hadoop-aws`, but Paimon's own S3 file
   IO (`paimon-s3`, which the stack's Flink carries) reads only the catalog options, and its loader
   is picked only when `s3.access-key` and `s3.secret-key` are among them.
   `GravitinoPaimonCatalog.copyS3OptionsBackToPaimonOptions` hands them back for `s3://` and
   `s3a://` warehouses, as upstream already does for OSS. This alone is the cause of the live
   failure: Gravitino vends the keys (below), and the connector moved them out of Paimon's sight.
2. **`gravitino.bypass.*` reaches Paimon.** `PaimonPropertiesConverter` dropped every property
   without a mapping, including the platform's `gravitino.bypass.catalog-key` (the workspace's rows
   in the shared JDBC database), `gravitino.bypass.s3.path.style.access` (RustFS) and
   `gravitino.bypass.cache-enabled`. It now strips the prefix, as the provider does on the server.
3. **The hidden secrets from the secrets directory.** Gravitino never returns `jdbc-password`,
   `s3-access-key-id` and `s3-secret-access-key`. `PaimonSecrets` fills them into the inner catalog's
   options from the directory of section 5 (`utils/ResinkSecrets`, shared with the fluss factory):
   - with `resink.tenant` (every platform workspace catalog): the files
     `paimon_<tenant>_jdbc_password`, `paimon_<tenant>_s3_access_key_id` and
     `paimon_<tenant>_s3_secret_access_key`, and any reference property is ignored;
   - without it: the files named by the catalog properties `jdbc-password.ref`,
     `s3-access-key-id.ref` and `s3-secret-access-key.ref`.

   A secret is read only where Paimon needs it: the JDBC password with `metastore=jdbc`, the keys
   with an S3 warehouse. A value already in the options (from `CREATE CATALOG`) is kept, and
   credentials Gravitino vends win over the files: `GravitinoPaimonCatalog.open` applies the vended
   credentials first and reads a file only for a secret still missing, so a catalog whose
   credentials are all vended needs no file (until c80503d the files were read first, and a missing
   one failed `open()` even when vending would have supplied it). A missing file fails `open()` with the catalog,
   the reference and the property named, never the value. Resolved values exist only in the inner
   catalog's options; they are not stored in Gravitino or in the store's descriptor, and not
   logged by the connector.

**Credential vending.** With no `credential-providers` property, Gravitino's
`BaseCatalog.propertiesWithCredentialProviders` detects providers from the hidden properties. It
then returns the S3 keys (`s3-secret-key`) and the JDBC user and password (`jdbc-user-password`)
from `GET .../objects/catalog/<name>/credentials` to any user who can use the catalog, and the
Paimon and Iceberg connectors apply them. The secrets files are the source where vending supplies
nothing: a catalog whose `credential-providers` names other providers, or a server with vending
off.

**Iceberg:** no gap today. `lakehouse-iceberg` hides the same three properties, but the Iceberg
connector applies the vended credentials, and Iceberg's `S3FileIO` reads them from the catalog
properties. Checked on the stack with the merged connector (4296c18): an Iceberg JDBC catalog on S3
reads and writes through the store. Without vending it would need the same resolution; not done.

Tests: `TestPaimonSecrets` (tenant rule, reference properties, inline values kept, only needed
secrets read, missing file, a reference cannot leave the directory), `TestPaimonPropertiesConverter`
(bypass and references), `TestGravitinoPaimonCatalog` (open resolves into the inner options only;
the S3 options reach Paimon; a missing file fails open; vended credentials with no file, vended
credentials winning over files, files filling only what vending left out), run in every Flink
version module.

**Upstreamable:** items 1 and 2 (a `paimon-s3` warehouse fails upstream the same way, and the
dropped bypass properties are an upstream gap). Item 3 is resink only.

## Not upstreamable as is

- The secrets and `COSTokenCredential` stubs (section 1): they exist only because the base is
  1.3.1.
- The `fluss` pass-through (section 5): the `fluss` provider is the fork's.
- The Paimon secrets resolution (section 7, item 3): the platform's secrets layout.
