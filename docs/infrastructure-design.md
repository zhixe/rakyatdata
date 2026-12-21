# Infrastructure design

`dev` is the development branch. `stg` runs a protected synthetic preview.
`prod` is the production source branch. Each hosted environment has its own
database and credentials.

## Public deployment

Use a dedicated Vercel Hobby project and Neon Free database. Keep the existing
staging project and its preview credentials separate. Apply the public
snapshot bootstrap and reader grants in the dedicated database. Follow the
[publication procedure](publication-transaction-dev.md).

In a clean checkout of the approved revision, place the verified normalized
artifacts at `api/_data/public-records.parquet` and `api/_data/cpi-records.parquet`
for their respective approved datasets. The build packages them inside the
function. Recheck each hash and size against its approved receipt
and inspect the build output before deployment.

Set `RAKYATDATA_PUBLIC_ENABLED=1` and `RAKYATDATA_PUBLIC_DATABASE_URL` only in
the dedicated project's Production environment. Enable Vercel's system
environment variables so the function receives `VERCEL_ENV=production`.
Use the pooled `public_snapshot_reader` connection to `rakyatdata_public`
with `sslmode=verify-full`. Store the connection string as a sensitive variable.

After the approved deployment, make unauthenticated requests to `/health`,
`/v1/datasets`, and the records route for each returned dataset ID. Compare a
pinned page with the current page. Follow `next_cursor` and check the source
and license.
Check deployment protection on staging separately. Record usage and error
rates against the free quotas. Keep the release revision, signed tag, and
previous deployment reference for rollback. To stop record access on the
first release, disable the dataset in `rakyatdata_public` and verify that
records return `403`. Turn off the opt-in and redeploy to retire the public
router. Vercel applies environment changes to new deployments.
