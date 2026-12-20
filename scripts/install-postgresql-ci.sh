#!/usr/bin/env bash
# Install the selected major from the signed upstream repository on CI only.
set -euo pipefail

if [[ "${GITHUB_ACTIONS:-}" != true || "${RUNNER_ENVIRONMENT:-}" != github-hosted ]]; then
    echo "PostgreSQL package setup is restricted to disposable hosted CI" >&2
    exit 1
fi
. /etc/os-release
[[ "$ID" == ubuntu && "$VERSION_CODENAME" == noble ]]

scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
key="$scratch/pgdg.asc"
curl --fail --silent --show-error --proto '=https' --connect-timeout 10 --max-time 60 \
    https://www.postgresql.org/media/keys/ACCC4CF8.asc -o "$key"

# Reject extra primary keys as well as a mismatched signing key.
fingerprints="$(gpg --batch --show-keys --with-colons "$key" |
    awk -F: '$1 == "pub" { primary = 1 } $1 == "fpr" && primary { print $10; primary = 0 }')"
[[ "$fingerprints" == B97B0AFCAA1A47F044F244A07FCC7D46ACCC4CF8 ]]

sudo install -D -m 0644 "$key" /usr/share/keyrings/rakyatdata-pgdg.asc
printf '%s\n' \
    'Types: deb' \
    'URIs: https://apt.postgresql.org/pub/repos/apt' \
    'Suites: noble-pgdg' \
    'Components: main' \
    'Signed-By: /usr/share/keyrings/rakyatdata-pgdg.asc' |
    sudo tee /etc/apt/sources.list.d/rakyatdata-pgdg.sources >/dev/null

# Runner package installation is not the test database. Avoid automatic
# creation of a default cluster; the acceptance script owns its own cluster.
if [[ -f /etc/postgresql-common/createcluster.conf ]]; then
    printf '\ncreate_main_cluster = false\n' |
        sudo tee -a /etc/postgresql-common/createcluster.conf >/dev/null
fi
sudo apt-get -o APT::Update::Error-Mode=any update
sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    postgresql-18 postgresql-client-18
dpkg-query -W postgresql-18 postgresql-client-18
/usr/lib/postgresql/18/bin/postgres --version
