# 0005. Keycloak for login; the gateway and every service check the token

- Status: accepted
- Date: 2026-11-23 (written down 2026-12-14)

## Context

The services need to know who is calling and what they may do: customers place and see their own orders, admins see all orders and flip the payment demo switch. Writing login, password storage and token issuing ourselves would be a lot of security-critical code that isn't the point of this project.

The services sit behind one API gateway. A common shortcut is to check the login only at the gateway and trust everything that reaches a service.

## Decision

- **Keycloak 26 is the identity provider** (OpenID Connect). Users log in there and get a signed JWT access token. The realm (roles `customer` and `admin`, a demo client, demo users, an audience mapper) is a JSON file in the repository and is imported when Keycloak starts, so every environment has the same setup.
- **Every service is an OAuth2 resource server** (Spring Security 7). It checks each token's signature against Keycloak's public keys, its expiry, its issuer, and its **audience** (`orderflow-api`). A token from the same Keycloak that was issued for another application is refused.
- **The gateway checks the token too**, and stops anything without a valid one with a 401 before it costs a service anything. Then the service checks again and applies its own rules.
- **Identity comes from the token, never from the request.** `POST /orders` has no customer field; the customer is the token's `preferred_username`. Someone else's order answers 404, not 403, so order ids can't be probed.
- **Keycloak's roles become Spring roles** in one shared converter (`realm_access.roles` → `ROLE_*`), in the `security` module, so every service reads tokens the same way.
- **Stateless:** no sessions, no cookies, so no CSRF protection is needed.

## Why

- **Keycloak** is open source, runs in one container, and is what many German companies and public-sector IT providers already run. Being able to say "I set up a realm, roles and an audience mapper" is worth more on a CV than a home-made login.
- **Checking in every service (defence in depth)** means a request that gets around the gateway, for example from inside the network, gets nothing. The gateway does the coarse check ("is there a valid token at all?"); the service that owns the data makes the decisions ("is this your order?").
- **Checking the audience** closes a gap people often miss: without it, any token from the same realm would work, including tokens meant for other applications.

## Consequences

- Keycloak must be up for new logins. Running services keep working while it is down: they cache its public keys and check signatures locally.
- Every token is checked twice. That costs a signature check (microseconds), not a network call.
- The issuer in the token must match what the services expect. Locally that is `http://localhost:8180/realms/orderflow` for the browser, curl and the containers alike (`KC_HOSTNAME`); the services fetch the keys from Keycloak's internal address (`OIDC_JWKS`). A public deployment needs a real hostname and HTTPS, and the issuer changes with it (see [the demo deployment](../deploy-demo.md)).
- The demo client allows the password grant, so a token is one `curl` away. That is for demos and tests only; a real web app would use the authorization code flow with PKCE, which the Swagger UI already does.
- The customer's email travels from the token into the order events, so notification-service needs no user database and doesn't depend on Keycloak. The cost is a little personal data in the event stream.

## In the code

- [`ApiSecurity`](../../security/src/main/java/io/github/zeralius/orderflow/security/ApiSecurity.java) (shared defaults), [`KeycloakJwt`](../../security/src/main/java/io/github/zeralius/orderflow/security/KeycloakJwt.java) (roles and user name)
- The gateway's rules: [`gateway/.../SecurityConfig`](../../gateway/src/main/java/io/github/zeralius/orderflow/gateway/SecurityConfig.java); a service's rules: [`OrderController`](../../order-service/src/main/java/io/github/zeralius/orderflow/order/api/OrderController.java)
- The realm: [`docker/keycloak/orderflow-realm.json`](../../docker/keycloak/orderflow-realm.json)
- Tested in `KeycloakJwtTest`, `OrderApiSecurityTest`, `PaymentApiSecurityTest`, `GatewayTest`, and end to end with real Keycloak logins in `OrderFlowSystemIT`
