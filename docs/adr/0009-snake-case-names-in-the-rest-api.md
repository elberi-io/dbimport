# ADR-0009: Use snake_case names in the REST API

- **Status:** Accepted
- **Date:** 2026-12-01

## Context

The REST API of 1.00.006 mixed two naming styles. 152 field names of
the request and response models were camelCase (`importPhaseType`),
while the configuration fields, the token fields and the password
fields were snake_case (`access_token`, `new_password`). Nine paths
had camelCase segments (`/users/createUser`), two query parameters were
camelCase (`listOnlyName`, `includeColumns`).

In Python the camelCase fields broke the naming rules of the code base
(ruff N815 and N803 were ignored for them). The UI takes its types from
the OpenAPI schema (`ui/openapi.json`), so a rename in the server shows
every UI use as a compile error. The UI is the only client in the
repository; the server publishes `/docs` and `/openapi.json`, so other
clients of 1.00.006 cannot be ruled out. The release after 1.00.006
already changes the REST API: times carry an offset (ADR-0007).

## Decision

We use snake_case for every name on the wire: request and response
fields, path segments and query parameters. Paths keep their verbs and
methods (`/users/create_user`). No aliases keep the old names, and a
request with an unknown field gets HTTP 422, so a client that still
sends an old name fails instead of saving defaults. The UI
uses the same names where it stores them (browser URL parameters, saved
search favourites under a new key).

## Alternatives considered

- **snake_case in Python, camelCase on the wire through pydantic
  aliases** - keeps the wire of 1.00.006, but every field has two names
  for good, the wire stays mixed, and the UI types keep the camelCase
  names.
- **A `/v2` API with snake_case next to the old one** - keeps old
  clients working, but doubles the routes and their tests with no known
  client of the old ones.

## Consequences

- Positive: one name per field in the models, the JSON, the OpenAPI
  schema and the UI types; N815 and N803 are checked everywhere.
- Negative: clients of 1.00.006 must rename the fields, paths and query
  parameters they use (upgrade note in `docs/install.rst`). Saved search
  favourites in the browser are lost on upgrade, and bookmarked UI links
  with filters open the unfiltered list.
- Negative: eleven database columns keep camelCase names
  (`validationMethod`, ...), so the REST field and the column differ in
  style; the ORM attributes are snake_case (ADR-0004).
