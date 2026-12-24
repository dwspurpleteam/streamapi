#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
export LAB=${LAB:-"${TMPDIR:-/tmp}/streamapi-jitsi-$UID"}
export CONFIG="$LAB/config"
umask 077
mkdir -p "$LAB"
if [[ ! -d "$LAB/docker-jitsi-meet" ]]; then
    git clone --quiet --depth 1 --branch stable-11509-2 https://github.com/jitsi/docker-jitsi-meet "$LAB/docker-jitsi-meet"
fi
stack="$LAB/docker-jitsi-meet"
if [[ ! -e "$stack/.env" ]]; then
    cp "$stack/env.example" "$stack/.env"
    "$stack/gen-passwords.sh"
fi
if [[ ! -e "$LAB/secret" ]]; then openssl rand -hex 32 > "$LAB/secret"; fi
STREAMAPI_SECRET=$(cat "$LAB/secret")
export STREAMAPI_SECRET
if [[ ! -e "$LAB/fixture-secret" ]]; then openssl rand -hex 32 > "$LAB/fixture-secret"; fi
FIXTURE_SECRET=$(cat "$LAB/fixture-secret")
export FIXTURE_SECRET
export PUBLIC_URL=https://meet.localhost:8443
export JITSI_IMAGE_VERSION=stable-11509-2
compose=(docker compose --project-name streamapi-jitsi --env-file "$stack/.env" -f "$stack/docker-compose.yml" -f "$repo/build/compose.yaml" -f "$repo/build/jitsi/compose.yaml")
if [[ ${JITSI_PERMISSIONS:-0} == 1 ]]; then
    compose+=(-f "$repo/build/jitsi/permissions.compose.yaml")
fi
case "${1:-up}" in
    down|ps|logs|config) "${compose[@]}" "$@"; exit ;;
    up|infra) ;;
    *) echo "usage: $0 [up|infra|down|ps|logs [SERVICE]|config]" >&2; exit 2 ;;
esac
mkdir -p "$LAB/fixture" "$CONFIG/web/keys" "$CONFIG/jicofo" "$CONFIG/prosody/prosody-plugins-custom"
if [[ ! -e "$CONFIG/web/keys/cert.crt" ]]; then
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=meet.localhost \
        -addext subjectAltName=DNS:meet.localhost -keyout "$CONFIG/web/keys/cert.key" -out "$CONFIG/web/keys/cert.crt"
fi
cp "$repo/../jitsi-meet/resources/prosody-plugins/mod_streamapi_events.lua" "$CONFIG/prosody/prosody-plugins-custom/"
# Match the stable release's SSRC signalling profile.
echo 'jicofo.conference.use-ssrc-rewriting = false' > "$CONFIG/jicofo/custom-jicofo.conf"
sed -e 's/127.0.0.1:190/0.0.0.0:190/g' -e 's/127.0.0.1:14222/nats:4222/' \
    -e 's/127.0.0.1:9000/fixture:9000/' "$repo/configs/local.yaml" > "$LAB/local.yaml"
cat >> "$LAB/local.yaml" <<YAML
platform: jitsi
jitsi:
  host: meet.localhost:8443
  action_url: http://muc.meet.jitsi:5280/streamapi/actions
  secret: "$STREAMAPI_SECRET"
  connect_timeout: 30s
  max_tracks: 256
  max_packet_bytes: 4096
YAML
# LAB is private. Rootless Docker maps the image's uid 1000 to a different host uid.
mkdir -p "$CONFIG"/storage/{prosody,web,transcripts} "$CONFIG/tmp/web-load-test"
chmod 777 "$CONFIG"/storage/{prosody,web,transcripts} "$CONFIG/tmp/web-load-test"
chmod 755 "$CONFIG/web" "$CONFIG/web/keys" "$CONFIG/jicofo" "$CONFIG/prosody/prosody-plugins-custom"
chmod 644 "$CONFIG/web/keys/"cert.{crt,key} "$CONFIG/jicofo/custom-jicofo.conf"
chmod 644 "$CONFIG/prosody/prosody-plugins-custom/mod_streamapi_events.lua"
if [[ ${1:-up} == infra ]]; then
    "${compose[@]}" up -d web prosody jicofo jvb nats
    exit
fi
if [[ ${JITSI_PERMISSIONS:-0} == 1 ]]; then
    # Compile against the exact upstream revisions used by the base images.
    for service in focus bridge; do
        if [[ $service == focus ]]; then
            project="$repo/../jicofo"
            module=jicofo
        else
            project="$repo/../jitsi-videobridge"
            module=jvb
        fi
        if [[ ${JITSI_USE_EXISTING_BUILDS:-0} != 1 ]]; then
            XDG_DATA_HOME="$LAB/kotlin" mvn -B -f "$project/pom.xml" \
                -Dmaven.repo.local="${JITSI_MAVEN_CACHE:-$LAB/maven}" -Dkotlin.compiler.daemon=false \
                -DskipTests -Dcheckstyle.skip -Dspotbugs.skip -Dktlint.skip package
        fi
        archive=$(find "$project/$module/target" -maxdepth 1 -name '*-archive.zip' -print -quit)
        [[ -n $archive ]]
        read -r digest _ < <(sha256sum "$archive")
        distribution="$LAB/distribution/$service-$digest"
        if [[ ! -d $distribution ]]; then
            mkdir -p "$LAB/distribution"
            unpacked=$(mktemp -d "$LAB/unpack.XXXXXX")
            unzip -q "$archive" -d "$unpacked"
            chmod -R a+rX "$unpacked"
            mv "$unpacked"/* "$distribution"
            rmdir "$unpacked"
        fi
        if [[ $service == focus ]]; then
            export JITSI_FOCUS_DIST="$distribution"
        else
            export JITSI_BRIDGE_DIST="$distribution"
        fi
    done
fi
cd "$repo"
CGO_ENABLED=0 go build -mod=vendor -o "$LAB/streamapi" ./cmd/streamapi
CGO_ENABLED=0 go build -mod=vendor -o "$LAB/routes-fixture" ./build/jitsi/fixture
"${compose[@]}" up -d web prosody jicofo jvb nats
"${compose[@]}" exec -T prosody prosodyctl --config /run/prosody/config/prosody.cfg.lua shell module reload streamapi_events muc.meet.jitsi || true
"${compose[@]}" up -d --force-recreate --no-deps fixture streamapi
