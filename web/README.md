# Sider website

One Next.js app that serves two sites, chosen by host in `src/proxy.ts`:

| Host | Pages |
| --- | --- |
| siderdb.vercel.app, and any other host | `/`: the SiderDB landing page |
| sider-cloud.vercel.app | `/`: the Sider Cloud landing page, `/docs`, `/console`, `/sign-in`, `/sign-up` |

On localhost the Cloud landing page is at `/cloud`.

## Run it

```bash
npm ci
cp .env.example .env.local   # then fill it in; everything in it is optional
npm run dev
```

Use `localhost`, not `127.0.0.1`: with `next start -H 127.0.0.1` Clerk's middleware makes Next.js proxy `/api/cloud` requests to itself, and they fail.

| Command | Does |
| --- | --- |
| `npm run lint` | ESLint |
| `npm test` | Tests, with Node's test runner (22.18 or newer). One runs a blueprint against a Sider built from this repository, so it needs Go |
| `npm run build` | Production build and type check |

## The console

The browser only talks to `/api/cloud/**` on this site. `src/lib/cloud-gateway.ts` forwards an allowlist of requests to the `sider-cloud` supervisor (`cmd/sider-cloud`) at `SIDER_CLOUD_URL`. It adds the admin token and the Clerk user id as `X-Sider-Owner`, and the supervisor shows each owner only their own databases.

Without Clerk keys nobody can sign in, and without `SIDER_CLOUD_URL` and `SIDER_CLOUD_ADMIN_TOKEN` the console says that it is not connected. Its demo mode shows invented data under a banner that says so.

A supervisor used by the deployed site must be reachable from Vercel, so a private address does not work, and it must be behind https because the admin token is sent with every request.

## Benchmarks

`src/data/benchmarks.ts` holds the published numbers. While `results` is empty, the page explains how to measure instead. Add only numbers that came out of `cmd/sider-bench`, together with the machine and commit they were measured on.
