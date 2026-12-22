#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR=""
if [[ -n "${BASH_SOURCE[0]:-}" ]]; then
  SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
fi
INSTALL_DIR="/opt/hubuum"
MODE="all"
WEB_FQDN=""
API_FQDN=""
API_PORT="8080"
SHARED_HOST_ROUTING=""
LETSENCRYPT_EMAIL=""
BACKEND_REF="main"
FRONTEND_REF="main"
BACKEND_REPO="https://github.com/hubuum/hubuum.git"
FRONTEND_REPO="https://github.com/hubuum/hubuum-frontend.git"
BACKEND_IMAGE="ghcr.io/hubuum/hubuum-server:main"
FRONTEND_IMAGE="ghcr.io/hubuum/hubuum-frontend:main"
IMAGE_TAG=""
BACKEND_TAG=""
FRONTEND_TAG=""
POSTGRES_IMAGE="docker.io/library/postgres:18.7-alpine3.24@sha256:ff64c9e3bdf8e2120107d3559de8db314e8305f7e38c5105903c6295876738ff"
VALKEY_IMAGE="docker.io/valkey/valkey:9.2.0-alpine@sha256:c8e2d17498838af5d91e12eb7c11220b3434a7b7131a333e3af52ad5e0b80882"
CADDY_IMAGE="docker.io/library/caddy:2.11.9-alpine@sha256:003a97808e781aa9f7e75cc2f43d34d461099031faf5e20faefb9f61126836f0"
MONITORING_ENABLED="false"
MONITORING_ASSETS_REF="auto"
MONITORING_DEPLOYMENT=""
MONITORING_HOST=""
GRAFANA_ADMIN_PASSWORD=""
GRAFANA_SECRET_KEY=""
PROMETHEUS_PASSWORD=""
PROMETHEUS_IMAGE="docker.io/prom/prometheus:v3.16.0@sha256:e04987641b57704f408e31f6373ba4138ecf27cb4a165d24aabb6c38fddd0f06"
GRAFANA_IMAGE="docker.io/grafana/grafana:13.3.1@sha256:0615ec4fbd4072004b7d86b46ded63013a74b7d6eb1119273dd89e8fa25c13cf"
PROMETHEUS_RETENTION_TIME="31d"
PROMETHEUS_RETENTION_SIZE="5GB"
PROMETHEUS_MEMORY_LIMIT="512m"
GRAFANA_MEMORY_LIMIT="512m"
EXTERNAL_DATABASE_URL=""
EXTERNAL_MIGRATION_DATABASE_URL=""
DATABASE_ROLE_MODE="single"
AUTH_CONFIG_HOST_PATH=""
AUTH_CONFIG_CONTAINER_PATH="/etc/hubuum/auth.toml"
NETWORK_SUBNET="172.30.42.0/24"
METRICS_ALLOW_CIDR=""
RECREATE="false"
PULL="true"
ENGINE="auto"
ENGINE_BIN=""
ENGINE_PATH=""
BUILD_FROM_SOURCE="false"
INSTALL_SYSTEMD="false"
SERVICE_NAME="hubuum"
ACTION="install"
PURGE="false"
SERVICE_NAME_SET="false"
SCRIPT_BASE_URL="https://raw.githubusercontent.com/hubuum/hubuum/main/scripts"
SCRIPT_REF=""
# Space-delimited list of config variables the caller set explicitly on the
# command line. Used to decide which values may be reused from an existing
# installation's .env on a re-run.
ARG_SET=""

usage() {
  cat <<'EOF'
Usage:
  install-single-host.sh --web hubuum.example.com --api hubuum-api.example.com --email admin@example.com
  install-single-host.sh --mode backend --api hubuum-api.example.com --email admin@example.com
  curl -fsSL https://raw.githubusercontent.com/hubuum/hubuum/main/scripts/install-single-host.sh | sudo bash -s -- --tag main --web hubuum.example.com --api hubuum-api.example.com --email admin@example.com

Options:
  --stop                  Stop the installed stack and exit
  --uninstall             Stop the stack, remove systemd unit if present, and exit
  --purge                 With --uninstall, also remove compose volumes and install directory
  --refresh-config        Refresh generated deployment files and management scripts without rolling
  --mode MODE             Install mode: all or backend. Default: all
  --dir PATH              Install directory. Default: /opt/hubuum
  --web FQDN              Public frontend hostname. Required in all mode
  --api FQDN              Public backend API hostname. Required
  --api-port PORT         Internal backend API listen port. Default: 8080
  --shared-host-routing MODE
                          Required when --web and --api are the same in all mode: bff, direct, or prefixed
  --email EMAIL           Let's Encrypt registration email. Required
  --tag TAG               Tag for both app images. Select a server image or tag on fresh installs
  --server-tag TAG        Backend tag, overriding --tag (alias: --backend-tag)
  --frontend-tag TAG      Frontend tag, overriding --tag
  --backend-image IMAGE   Backend image with a tag or digest, overriding tag options
                          Use --server-tag main for development builds
  --frontend-image IMAGE  Full frontend image reference, overriding tag options
                          Default: ghcr.io/hubuum/hubuum-frontend:main
  --database-url URL      Existing Postgres URL. If set, no Postgres container is created
  --migration-database-url URL
                          Migrator Postgres URL required for split database roles
  --database-role-mode MODE
                          Database roles: single or split. Default: single
  --auth-config PATH      Host auth-provider TOML file to mount read-only in the API container
  --engine ENGINE         Container engine: auto, docker, or podman. Default: auto
  --postgres-image IMAGE  Postgres image. Default: PostgreSQL 18.7 on Alpine 3.24 (digest-pinned)
  --valkey-image IMAGE    Valkey image. Default: Valkey 9.2.0 on Alpine (digest-pinned)
  --caddy-image IMAGE     Caddy image. Default: Caddy 2.11.9 on Alpine (digest-pinned)
  --monitoring            Install Prometheus and Grafana under /prometheus/ and /grafana/
  --monitoring-ref REF    Operator-package Git ref (default: derive from backend image)
  --prometheus-image IMAGE
                          Override the pinned Prometheus image
  --grafana-image IMAGE   Override the pinned Grafana image
  --network-subnet CIDR   Container bridge subnet. Default: 172.30.42.0/24
  --metrics-allow-cidr CIDR
                          Client networks allowed to scrape /metrics through Caddy.
                          Default: the container bridge subnet. Pass a public
                          Prometheus range (for example 203.0.113.0/24) to scrape
                          from outside; every other client receives 404.
  --systemd               Install and enable a systemd service
  --service-name NAME     systemd service name. Default: hubuum
  --no-systemd            Do not install or enable a systemd service. Default
  --script-base-url URL   Base URL for management scripts when installing via curl
  --script-ref REF        Git ref used to derive raw GitHub management script URLs
  --build-from-source     Clone repositories and build app images locally
  --backend-ref REF       Source build backend Git ref. Default: main
  --frontend-ref REF      Source build frontend Git ref. Default: main
  --backend-repo URL      Source build backend Git repository
  --frontend-repo URL     Source build frontend Git repository
  --no-pull               Do not pull dependency/base images before starting
  --recreate              Regenerate .env secrets even if they exist
  -h, --help              Show this help

Image choices are saved in .env and reused on later installs and updates.
Tag options keep the configured image repository and replace any tag or digest.
Tag options apply to published images; source builds use --backend-ref/--frontend-ref.
EOF
}

die() {
  echo "ERROR: $*" >&2
  exit 1
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"
}

quote_env() {
  local value="$1"
  value="${value//\\/\\\\}"
  value="${value//\"/\\\"}"
  printf '"%s"' "$value"
}

random_hex() {
  openssl rand -hex "$1" | tr -d '\n'
}

read_env_value() {
  local key="$1"
  local line

  [[ -f "$ENV_FILE" ]] || return 1
  line="$(grep -E "^${key}=" "$ENV_FILE" | tail -n 1 || true)"
  [[ -n "$line" ]] || return 1
  line="${line#*=}"
  line="${line%\"}"
  line="${line#\"}"
  printf '%s' "$line"
}

absolute_config_path() {
  local path="$1"
  local directory

  [[ -f "$path" ]] || die "auth config is not a regular file: $path"
  [[ -r "$path" ]] || die "auth config is not readable: $path"
  directory="$(cd -- "$(dirname -- "$path")" && pwd -P)" || die "cannot resolve auth config path: $path"
  printf '%s/%s' "$directory" "$(basename -- "$path")"
}

validate_image_tag() {
  local option="$1" tag="$2"
  [[ "$tag" =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]] ||
    die "$option requires a valid image tag (1-128 letters, digits, underscores, dots or hyphens; must start with a letter, digit or underscore)"
}

image_with_tag() {
  local repository="${1%%@*}"
  local tag="$2"
  # A colon in the final path component is a tag; a registry port is not.
  if [[ "${repository##*/}" == *:* ]]; then
    repository="${repository%:*}"
  fi
  printf '%s:%s' "$repository" "$tag"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode) MODE="$2"; ARG_SET+=" MODE"; shift 2 ;;
    --stop) ACTION="stop"; shift ;;
    --uninstall) ACTION="uninstall"; shift ;;
    --refresh-config) ACTION="refresh-config"; shift ;;
    --purge) PURGE="true"; shift ;;
    --dir) INSTALL_DIR="$2"; shift 2 ;;
    --web) WEB_FQDN="$2"; ARG_SET+=" WEB_FQDN"; shift 2 ;;
    --api) API_FQDN="$2"; ARG_SET+=" API_FQDN"; shift 2 ;;
    --api-port) API_PORT="$2"; ARG_SET+=" API_PORT"; shift 2 ;;
    --shared-host-routing) SHARED_HOST_ROUTING="$2"; ARG_SET+=" SHARED_HOST_ROUTING"; shift 2 ;;
    --email) LETSENCRYPT_EMAIL="$2"; ARG_SET+=" LETSENCRYPT_EMAIL"; shift 2 ;;
    --tag) validate_image_tag "$1" "${2:-}"; IMAGE_TAG="$2"; shift 2 ;;
    --server-tag|--backend-tag) validate_image_tag "$1" "${2:-}"; BACKEND_TAG="$2"; shift 2 ;;
    --frontend-tag) validate_image_tag "$1" "${2:-}"; FRONTEND_TAG="$2"; shift 2 ;;
    --backend-image) BACKEND_IMAGE="$2"; ARG_SET+=" BACKEND_IMAGE"; shift 2 ;;
    --frontend-image) FRONTEND_IMAGE="$2"; ARG_SET+=" FRONTEND_IMAGE"; shift 2 ;;
    --backend-ref) BACKEND_REF="$2"; ARG_SET+=" BACKEND_REF"; shift 2 ;;
    --frontend-ref) FRONTEND_REF="$2"; ARG_SET+=" FRONTEND_REF"; shift 2 ;;
    --backend-repo) BACKEND_REPO="$2"; ARG_SET+=" BACKEND_REPO"; shift 2 ;;
    --frontend-repo) FRONTEND_REPO="$2"; ARG_SET+=" FRONTEND_REPO"; shift 2 ;;
    --database-url) EXTERNAL_DATABASE_URL="$2"; ARG_SET+=" EXTERNAL_DATABASE_URL"; shift 2 ;;
    --migration-database-url) EXTERNAL_MIGRATION_DATABASE_URL="$2"; ARG_SET+=" EXTERNAL_MIGRATION_DATABASE_URL"; shift 2 ;;
    --database-role-mode) DATABASE_ROLE_MODE="$2"; ARG_SET+=" DATABASE_ROLE_MODE"; shift 2 ;;
    --auth-config) AUTH_CONFIG_HOST_PATH="$2"; ARG_SET+=" AUTH_CONFIG_HOST_PATH"; shift 2 ;;
    --engine) ENGINE="$2"; shift 2 ;;
    --postgres-image) POSTGRES_IMAGE="$2"; ARG_SET+=" POSTGRES_IMAGE"; shift 2 ;;
    --valkey-image) VALKEY_IMAGE="$2"; ARG_SET+=" VALKEY_IMAGE"; shift 2 ;;
    --caddy-image) CADDY_IMAGE="$2"; ARG_SET+=" CADDY_IMAGE"; shift 2 ;;
    --monitoring) MONITORING_ENABLED="true"; ARG_SET+=" MONITORING_ENABLED"; shift ;;
    --monitoring-ref) MONITORING_ASSETS_REF="$2"; ARG_SET+=" MONITORING_ASSETS_REF"; shift 2 ;;
    --prometheus-image) PROMETHEUS_IMAGE="$2"; ARG_SET+=" PROMETHEUS_IMAGE"; shift 2 ;;
    --grafana-image) GRAFANA_IMAGE="$2"; ARG_SET+=" GRAFANA_IMAGE"; shift 2 ;;
    --network-subnet) NETWORK_SUBNET="$2"; ARG_SET+=" NETWORK_SUBNET"; shift 2 ;;
    --metrics-allow-cidr) METRICS_ALLOW_CIDR="$2"; ARG_SET+=" METRICS_ALLOW_CIDR"; shift 2 ;;
    --systemd) INSTALL_SYSTEMD="true"; shift ;;
    --service-name) SERVICE_NAME="$2"; SERVICE_NAME_SET="true"; shift 2 ;;
    --no-systemd) INSTALL_SYSTEMD="false"; shift ;;
    --script-base-url) SCRIPT_BASE_URL="${2%/}"; ARG_SET+=" SCRIPT_BASE_URL"; shift 2 ;;
    --script-ref) SCRIPT_REF="$2"; ARG_SET+=" SCRIPT_BASE_URL"; shift 2 ;;
    --build-from-source) BUILD_FROM_SOURCE="true"; ARG_SET+=" BUILD_FROM_SOURCE"; shift ;;
    --no-pull) PULL="false"; shift ;;
    --recreate) RECREATE="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage; exit 2 ;;
  esac
done

ENV_FILE="$INSTALL_DIR/.env"

generates_deployment_files() {
  [[ "$ACTION" == "install" || "$ACTION" == "refresh-config" ]]
}

if [[ "$ACTION" == "install" && -f "$ENV_FILE" ]]; then
  export HUBUUM_ROLLOUT_REQUIRE_PREFLIGHT=true
fi
if [[ "$ACTION" == "refresh-config" && ! -f "$ENV_FILE" ]]; then
  die "missing $ENV_FILE; run install-single-host.sh first"
fi

arg_was_set() {
  [[ " $ARG_SET " == *" $1 "* ]]
}

# Reuse a value from an existing installation's .env when the caller did not
# pass it explicitly, leaving the hardcoded default in place only for a fresh
# install. This is what lets a bare re-run (including curl | bash) update an
# existing deployment in place without re-specifying every argument.
reuse_from_env() {
  local var="$1" key="$2" val
  arg_was_set "$var" && return 0
  [[ -f "$ENV_FILE" ]] || return 0
  val="$(read_env_value "$key" || true)"
  [[ -n "$val" ]] || return 0
  printf -v "$var" '%s' "$val"
}

if generates_deployment_files && [[ -f "$ENV_FILE" ]]; then
  reuse_from_env MODE INSTALL_MODE
  reuse_from_env WEB_FQDN WEB_FQDN
  reuse_from_env API_FQDN API_FQDN
  reuse_from_env API_PORT HUBUUM_BIND_PORT
  reuse_from_env SHARED_HOST_ROUTING SHARED_HOST_ROUTING
  reuse_from_env LETSENCRYPT_EMAIL LETSENCRYPT_EMAIL
  reuse_from_env BACKEND_IMAGE BACKEND_IMAGE
  reuse_from_env FRONTEND_IMAGE FRONTEND_IMAGE
  reuse_from_env POSTGRES_IMAGE POSTGRES_IMAGE
  reuse_from_env VALKEY_IMAGE VALKEY_IMAGE
  reuse_from_env CADDY_IMAGE CADDY_IMAGE
  for setting in MONITORING_ENABLED MONITORING_ASSETS_REF MONITORING_DEPLOYMENT MONITORING_HOST \
    GRAFANA_ADMIN_PASSWORD GRAFANA_SECRET_KEY PROMETHEUS_PASSWORD \
    PROMETHEUS_IMAGE GRAFANA_IMAGE PROMETHEUS_RETENTION_TIME PROMETHEUS_RETENTION_SIZE \
    PROMETHEUS_MEMORY_LIMIT GRAFANA_MEMORY_LIMIT; do
    reuse_from_env "$setting" "$setting"
  done
  reuse_from_env BACKEND_REF BACKEND_REF
  reuse_from_env FRONTEND_REF FRONTEND_REF
  reuse_from_env BACKEND_REPO BACKEND_REPO
  reuse_from_env FRONTEND_REPO FRONTEND_REPO
  reuse_from_env BUILD_FROM_SOURCE BUILD_FROM_SOURCE
  reuse_from_env NETWORK_SUBNET HUBUUM_CLIENT_ALLOWLIST
  reuse_from_env METRICS_ALLOW_CIDR METRICS_ALLOW_CIDR
  reuse_from_env DATABASE_ROLE_MODE HUBUUM_DATABASE_ROLE_MODE
  reuse_from_env AUTH_CONFIG_HOST_PATH HUBUUM_AUTH_CONFIG_HOST_PATH
  reuse_from_env SCRIPT_BASE_URL MANAGEMENT_SCRIPT_BASE_URL
  if ! arg_was_set DATABASE_ROLE_MODE \
    && [[ -z "$(read_env_value HUBUUM_DATABASE_ROLE_MODE || true)" ]] \
    && [[ -n "$(read_env_value POSTGRES_MIGRATOR_PASSWORD || true)" ]] \
    && [[ -n "$(read_env_value POSTGRES_RUNTIME_PASSWORD || true)" ]]; then
    # Installations generated while split roles were mandatory predate the
    # topology setting. Preserve their established credential boundary.
    DATABASE_ROLE_MODE="split"
  fi
fi

if [[ -n "$IMAGE_TAG$BACKEND_TAG$FRONTEND_TAG" ]]; then
  [[ "$BUILD_FROM_SOURCE" != "true" ]] || die "image tag options cannot be used with source builds; use --backend-ref and --frontend-ref when installing"
  if ! arg_was_set BACKEND_IMAGE && [[ -n "${BACKEND_TAG:-$IMAGE_TAG}" ]]; then
    BACKEND_IMAGE="$(image_with_tag "$BACKEND_IMAGE" "${BACKEND_TAG:-$IMAGE_TAG}")"
    ARG_SET+=" BACKEND_IMAGE"
  fi
  if ! arg_was_set FRONTEND_IMAGE && [[ -n "${FRONTEND_TAG:-$IMAGE_TAG}" ]]; then
    FRONTEND_IMAGE="$(image_with_tag "$FRONTEND_IMAGE" "${FRONTEND_TAG:-$IMAGE_TAG}")"
    ARG_SET+=" FRONTEND_IMAGE"
  fi
fi

[[ "$MODE" == "all" || "$MODE" == "backend" ]] || die "--mode must be all or backend"
METRICS_ALLOW_CIDR="${METRICS_ALLOW_CIDR:-$NETWORK_SUBNET}"
if [[ ! "$METRICS_ALLOW_CIDR" =~ ^[0-9a-fA-F:.]+/[0-9]+(,[0-9a-fA-F:.]+/[0-9]+)*$ ]]; then
  die "--metrics-allow-cidr requires a CIDR or comma-separated CIDRs"
fi
METRICS_REMOTE_IPS="${METRICS_ALLOW_CIDR//,/ }"
[[ "$DATABASE_ROLE_MODE" == "single" || "$DATABASE_ROLE_MODE" == "split" ]] || die "--database-role-mode must be single or split"
[[ "$ENGINE" == "auto" || "$ENGINE" == "docker" || "$ENGINE" == "podman" ]] || die "--engine must be auto, docker, or podman"
[[ "$MONITORING_ENABLED" == "true" || "$MONITORING_ENABLED" == "false" ]] || die "MONITORING_ENABLED must be true or false"
[[ "$API_PORT" =~ ^[0-9]+$ && "$API_PORT" -ge 1 && "$API_PORT" -le 65535 ]] || die "--api-port must be an integer between 1 and 65535"
if [[ -n "$SHARED_HOST_ROUTING" && "$SHARED_HOST_ROUTING" != "bff" && "$SHARED_HOST_ROUTING" != "direct" && "$SHARED_HOST_ROUTING" != "prefixed" ]]; then
  die "--shared-host-routing must be bff, direct, or prefixed"
fi
SERVICE_NAME="${SERVICE_NAME%.service}"
if [[ "$PURGE" == "true" && "$ACTION" != "uninstall" ]]; then
  die "--purge can only be used with --uninstall"
fi
if generates_deployment_files && [[ "$BUILD_FROM_SOURCE" != "true" ]]; then
  if [[ ! -f "$ENV_FILE" ]] && ! arg_was_set BACKEND_IMAGE; then
    die "select a server release with --server-tag vX.Y.Z, --tag or --backend-image (use --tag main for development)"
  fi
  image_name="${BACKEND_IMAGE%%@*}"
  release=""
  if [[ "${image_name##*/}" == *:* ]]; then
    release="${image_name##*:}"
    validate_image_tag --backend-image "$release"
  elif [[ "$BACKEND_IMAGE" != *@?*:?* ]]; then
    die "--backend-image requires an explicit tag or digest to avoid implicit latest"
  fi
  if [[ "$release" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9_.-]+)?$ ]] && ! arg_was_set SCRIPT_BASE_URL; then
    SCRIPT_REF="$release"
    ARG_SET+=" SCRIPT_BASE_URL"
  elif [[ "$release" == "latest" ]]; then
    die "select the exact server release with --server-tag vX.Y.Z instead of latest"
  fi
fi
if [[ -n "$SCRIPT_REF" ]]; then
  SCRIPT_BASE_URL="https://raw.githubusercontent.com/hubuum/hubuum/${SCRIPT_REF}/scripts"
fi
if generates_deployment_files && [[ -z "$API_FQDN" ]]; then
  usage
  exit 2
fi
if generates_deployment_files && [[ -z "$LETSENCRYPT_EMAIL" ]]; then
  usage
  exit 2
fi
if generates_deployment_files && [[ "$MODE" == "all" && -z "$WEB_FQDN" ]]; then
  usage
  exit 2
fi
if generates_deployment_files && [[ "$MODE" == "all" && "$WEB_FQDN" == "$API_FQDN" && -z "$SHARED_HOST_ROUTING" ]]; then
  die "--shared-host-routing is required when --web and --api use the same hostname"
fi
if generates_deployment_files && [[ "$MODE" == "all" && "$WEB_FQDN" != "$API_FQDN" && -n "$SHARED_HOST_ROUTING" ]]; then
  die "--shared-host-routing only applies when --web and --api use the same hostname"
fi
if generates_deployment_files && [[ "$MODE" == "backend" && -n "$SHARED_HOST_ROUTING" ]]; then
  die "--shared-host-routing only applies in all mode"
fi
if [[ "$EUID" -ne 0 ]]; then
  die "run as root, or via sudo"
fi

ENV_FILE="$INSTALL_DIR/.env"

detect_engine() {
  if [[ "$ENGINE" == "docker" || "$ENGINE" == "auto" ]]; then
    if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
      ENGINE="docker"
      ENGINE_BIN="docker"
      return 0
    fi

    [[ "$ENGINE" == "auto" ]] || die "docker compose plugin is required"
  fi

  if [[ "$ENGINE" == "podman" || "$ENGINE" == "auto" ]]; then
    if command -v podman >/dev/null 2>&1 && podman compose version >/dev/null 2>&1; then
      ENGINE="podman"
      ENGINE_BIN="podman"
      return 0
    fi

    [[ "$ENGINE" == "auto" ]] || die "podman compose is required"
  fi

  die "no supported compose engine found; install docker compose or podman compose"
}

load_existing_runtime() {
  [[ -f "$ENV_FILE" ]] || return 0

  if [[ "$ENGINE" == "auto" ]]; then
    ENGINE="$(read_env_value CONTAINER_ENGINE || printf 'auto')"
  fi
  if [[ "$SERVICE_NAME_SET" != "true" ]]; then
    SERVICE_NAME="$(read_env_value SYSTEMD_SERVICE_NAME || printf '%s' "$SERVICE_NAME")"
    SERVICE_NAME="${SERVICE_NAME%.service}"
  fi
}

systemd_available() {
  [[ -d /run/systemd/system ]] && command -v systemctl >/dev/null 2>&1
}

systemd_unit_exists() {
  systemd_available && systemctl cat "${SERVICE_NAME}.service" >/dev/null 2>&1
}

compose_down() {
  local purge_flag="${1:-false}"

  [[ -f "$INSTALL_DIR/compose.yml" ]] || return 0
  cd "$INSTALL_DIR"
  if [[ "$purge_flag" == "true" ]]; then
    "${COMPOSE_CMD[@]}" down -v --remove-orphans
  else
    "${COMPOSE_CMD[@]}" down --remove-orphans
  fi
}

stop_stack() {
  if systemd_unit_exists; then
    systemctl stop "$SERVICE_NAME"
  else
    compose_down false
  fi
}

uninstall_stack() {
  if systemd_unit_exists; then
    systemctl stop "$SERVICE_NAME" || true
    systemctl disable "$SERVICE_NAME" || true
    rm -f "/etc/systemd/system/${SERVICE_NAME}.service"
    systemctl daemon-reload
  fi

  compose_down "$PURGE"

  if [[ "$PURGE" == "true" ]]; then
    rm -rf "$INSTALL_DIR"
  fi
}

load_existing_runtime
detect_engine
ENGINE_PATH="$(command -v "$ENGINE_BIN")"
if [[ "$ENGINE_BIN" == "podman" ]]; then
  export PODMAN_COMPOSE_WARNING_LOGS=false
fi
COMPOSE_CMD=("$ENGINE_PATH" compose --env-file .env -f compose.yml)

if [[ "$ACTION" == "stop" ]]; then
  stop_stack
  echo "Hubuum stack stopped."
  exit 0
fi

if [[ "$ACTION" == "uninstall" ]]; then
  uninstall_stack
  if [[ "$PURGE" == "true" ]]; then
    echo "Hubuum stack uninstalled and install directory removed."
  else
    echo "Hubuum stack uninstalled. Install files and volumes were preserved."
  fi
  exit 0
fi

need_cmd openssl
if [[ "$BUILD_FROM_SOURCE" == "true" && "$ACTION" != "refresh-config" ]]; then
  need_cmd git
fi

mkdir -p "$INSTALL_DIR"
if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  mkdir -p "$INSTALL_DIR/src"
fi

if [[ -z "$AUTH_CONFIG_HOST_PATH" ]]; then
  AUTH_CONFIG_HOST_PATH="$INSTALL_DIR/auth.toml"
  if [[ ! -e "$AUTH_CONFIG_HOST_PATH" ]]; then
    install -m 0644 /dev/null "$AUTH_CONFIG_HOST_PATH"
  fi
fi
AUTH_CONFIG_HOST_PATH="$(absolute_config_path "$AUTH_CONFIG_HOST_PATH")"
# The generated local-only placeholder is empty, but the non-root server must
# still be able to open it. Repair older empty placeholders during refresh too.
# Leave populated files and other auth-config paths untouched.
if [[ "$AUTH_CONFIG_HOST_PATH" == "$(cd -- "$INSTALL_DIR" && pwd -P)/auth.toml" && ! -s "$AUTH_CONFIG_HOST_PATH" ]]; then
  chmod 0644 "$AUTH_CONFIG_HOST_PATH"
fi

# Pin the helpers to this installer, including when it is run from stdin.
# Regenerate the digests with sha256sum when a helper changes.
install_management_script() {
  local name="$1" digest="$2" path="$stage/$1"
  if [[ "$name" == install-single-host.sh && -n "${BASH_SOURCE[0]:-}" && -f "${BASH_SOURCE[0]}" ]]; then
    cp "${BASH_SOURCE[0]}" "$path"
  elif [[ -n "$SCRIPT_DIR" && ! "$SCRIPT_DIR" -ef "$INSTALL_DIR" && -f "$SCRIPT_DIR/$name" ]]; then
    cp "$SCRIPT_DIR/$name" "$path"
  else
    curl -fsSL "$SCRIPT_BASE_URL/$name" -o "$path" || die "could not fetch $name"
  fi
  if [[ -n "$digest" ]] && ! printf '%s  %s\n' "$digest" "$path" | sha256sum -c - >/dev/null; then
    die "checksum mismatch for $name; check the installer and script release"
  fi
  [[ -s "$path" ]] && bash -n "$path" || die "invalid management script: $name"
  chmod 0755 "$path"
}

# Do not replace any installed script until the entire set has arrived.
(
  stage="$(mktemp -d "$INSTALL_DIR/.management.XXXXXX")"
  trap 'rm -rf "$stage"' EXIT
  install_management_script install-single-host.sh ""
  install_management_script update-single-host.sh 5ffd9580e90b1bc097cd2db4658b81a0a4fdf2885df5ac45e737cfc9759867e6
  install_management_script single-host-rollout.sh a629c6c4843e02b4a45f6e4d2008bfc5ca3d87ce88f90e21f1b823533d3b4caf
  install_management_script single-host-monitoring.sh 1bc2c10d8d19a805ee77d01d0a18b9d81f3f7cc08bca0f5e288b2e9596b88802
  install_management_script stop-single-host.sh 2180b761841186ff5ab1c3521ca2e2de4dfef01c5e8c4c126fe8f26d41ff0f95
  install_management_script uninstall-single-host.sh fcf363295fb21a95acdc6f66a1569a22be277cb1301ed1a4d05a9033a5b67ef9
  mv "$stage"/*.sh "$INSTALL_DIR/"
)


clone_or_update() {
  local repo_url="$1"
  local dest="$2"
  local ref="$3"

  if [[ -e "$dest" && ! -d "$dest/.git" ]]; then
    die "$dest exists but is not a Git checkout"
  fi

  if [[ ! -d "$dest/.git" ]]; then
    git clone "$repo_url" "$dest"
  fi

  git -C "$dest" remote set-url origin "$repo_url"
  git -C "$dest" fetch --tags --prune origin

  if git -C "$dest" show-ref --verify --quiet "refs/remotes/origin/$ref"; then
    git -C "$dest" checkout -B "$ref" "origin/$ref"
  else
    git -C "$dest" checkout "$ref"
  fi
}

if [[ "$BUILD_FROM_SOURCE" == "true" && "$ACTION" != "refresh-config" ]]; then
  clone_or_update "$BACKEND_REPO" "$INSTALL_DIR/src/hubuum" "$BACKEND_REF"
  if [[ "$MODE" == "all" ]]; then
    clone_or_update "$FRONTEND_REPO" "$INSTALL_DIR/src/hubuum-frontend" "$FRONTEND_REF"
  fi
fi

ENV_FILE="$INSTALL_DIR/.env"

POSTGRES_PASSWORD=""
POSTGRES_MIGRATOR_PASSWORD=""
POSTGRES_RUNTIME_PASSWORD=""
HUBUUM_TOKEN_HASH_KEY=""
# These keys protect durable ciphertext. Preserve every version, including on
# --recreate, and never replace the material behind an existing reference.
runtime_key_ref="$(read_env_value HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF || true)"
runtime_key_lines=""
auth_env_lines=""
if [[ -f "$ENV_FILE" ]]; then
  # Keep operator-supplied single-line Compose assignments, including JSON quoting.
  auth_env_lines="$(grep -E '^(HUBUUM_AUTH_BROWSER|HUBUUM_AUTH_RUNTIME_ALLOW_PRIVATE_TARGETS|HUBUUM_AUTH_RUNTIME_LOCKED_PROVIDERS|AUTH_BROWSER_ORIGIN|AUTH_BFF_RETURN_TARGET_ID)=' "$ENV_FILE" || true)"
  runtime_key_lines="$(grep -E '^HUBUUM_RUNTIME_SETTINGS_KEY_[A-Z0-9_]+=' "$ENV_FILE" || true)"
fi
if [[ -n "$runtime_key_ref" ]]; then
  [[ "$runtime_key_ref" =~ ^[a-zA-Z0-9_-]{1,128}$ ]] || die "invalid runtime settings encryption key reference"
  runtime_active_var="HUBUUM_RUNTIME_SETTINGS_KEY_$(printf '%s' "$runtime_key_ref" | tr '[:lower:]-' '[:upper:]_')"
  [[ -n "$(read_env_value "$runtime_active_var" || true)" ]] ||
    die "restore the configured runtime settings encryption key before updating"
elif [[ -n "$runtime_key_lines" ]]; then
  die "set HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF to an existing runtime settings key before updating"
else
  runtime_key_ref=deployment
  runtime_key_lines="HUBUUM_RUNTIME_SETTINGS_KEY_DEPLOYMENT=base64:$(openssl rand -base64 32)"
fi
EXISTING_POSTGRES_PASSWORD="$(read_env_value POSTGRES_PASSWORD || true)"
EXISTING_POSTGRES_MIGRATOR_PASSWORD="$(read_env_value POSTGRES_MIGRATOR_PASSWORD || true)"
EXISTING_POSTGRES_RUNTIME_PASSWORD="$(read_env_value POSTGRES_RUNTIME_PASSWORD || true)"
if [[ "$RECREATE" != "true" ]]; then
  if [[ -z "$EXTERNAL_DATABASE_URL" && "$(read_env_value DATABASE_MANAGED || true)" == "false" ]]; then
    EXTERNAL_DATABASE_URL="$(read_env_value HUBUUM_DATABASE_URL || true)"
    EXTERNAL_MIGRATION_DATABASE_URL="$(read_env_value HUBUUM_MIGRATION_DATABASE_URL || true)"
  fi
  POSTGRES_PASSWORD="$EXISTING_POSTGRES_PASSWORD"
  POSTGRES_MIGRATOR_PASSWORD="$EXISTING_POSTGRES_MIGRATOR_PASSWORD"
  POSTGRES_RUNTIME_PASSWORD="$EXISTING_POSTGRES_RUNTIME_PASSWORD"
  HUBUUM_TOKEN_HASH_KEY="$(read_env_value HUBUUM_TOKEN_HASH_KEY || true)"
fi

# A managed Postgres data volume is initialized with the password only on first
# boot; rotating it afterwards leaves the stored credential out of sync and
# breaks authentication. Preserve the existing password on --recreate and tell
# the operator how to perform a real reset.
if [[ "$RECREATE" == "true" && -z "$EXTERNAL_DATABASE_URL" && -n "$EXISTING_POSTGRES_PASSWORD" ]]; then
  echo "WARNING: --recreate does not rotate the managed Postgres password, because the existing database volume was initialized with it. Rotating it would break authentication. To reset the database, uninstall with --purge first, then reinstall." >&2
  POSTGRES_PASSWORD="$EXISTING_POSTGRES_PASSWORD"
  POSTGRES_MIGRATOR_PASSWORD="$EXISTING_POSTGRES_MIGRATOR_PASSWORD"
  POSTGRES_RUNTIME_PASSWORD="$EXISTING_POSTGRES_RUNTIME_PASSWORD"
fi

[[ -n "$POSTGRES_PASSWORD" ]] || POSTGRES_PASSWORD="$(random_hex 32)"
if [[ "$DATABASE_ROLE_MODE" == "split" ]]; then
  [[ -n "$POSTGRES_MIGRATOR_PASSWORD" ]] || POSTGRES_MIGRATOR_PASSWORD="$(random_hex 32)"
  [[ -n "$POSTGRES_RUNTIME_PASSWORD" ]] || POSTGRES_RUNTIME_PASSWORD="$(random_hex 32)"
fi
[[ -n "$HUBUUM_TOKEN_HASH_KEY" ]] || HUBUUM_TOKEN_HASH_KEY="$(random_hex 32)"

DATABASE_MANAGED="true"
if [[ "$DATABASE_ROLE_MODE" == "split" ]]; then
  HUBUUM_DATABASE_URL="postgres://hubuum_runtime:${POSTGRES_RUNTIME_PASSWORD}@postgres:5432/hubuum?sslmode=disable"
  HUBUUM_MIGRATION_DATABASE_URL="postgres://hubuum_migrator:${POSTGRES_MIGRATOR_PASSWORD}@postgres:5432/hubuum?sslmode=disable"
  HUBUUM_DATABASE_PRIVILEGE_MODE="strict"
else
  HUBUUM_DATABASE_URL="postgres://hubuum:${POSTGRES_PASSWORD}@postgres:5432/hubuum?sslmode=disable"
  HUBUUM_MIGRATION_DATABASE_URL="$HUBUUM_DATABASE_URL"
  HUBUUM_DATABASE_PRIVILEGE_MODE="warn"
fi
if [[ -n "$EXTERNAL_DATABASE_URL" ]]; then
  if [[ "$DATABASE_ROLE_MODE" == "split" && -z "$EXTERNAL_MIGRATION_DATABASE_URL" ]]; then
    die "--migration-database-url is required with --database-role-mode split"
  fi
  DATABASE_MANAGED="false"
  HUBUUM_DATABASE_URL="$EXTERNAL_DATABASE_URL"
  HUBUUM_MIGRATION_DATABASE_URL="${EXTERNAL_MIGRATION_DATABASE_URL:-$EXTERNAL_DATABASE_URL}"
fi

LOGIN_RATE_LIMIT_BACKEND="memory"
if [[ "$MODE" == "all" ]]; then
  LOGIN_RATE_LIMIT_BACKEND="valkey"
fi

MONITORING_CADDY_IMPORT=""
# Load saved monitoring settings even when disabled: the retained Grafana
# database still requires its original credentials and encryption key.
# shellcheck source=scripts/single-host-monitoring.sh
source "$INSTALL_DIR/single-host-monitoring.sh"
if [[ "$MONITORING_ENABLED" == "true" ]]; then
  hubuum_prepare_monitoring
  MONITORING_CADDY_IMPORT="import monitoring"
fi

write_deployment_env() {
  printf 'INSTALL_MODE=%s\n' "$MODE"
  printf 'WEB_FQDN=%s\n' "$WEB_FQDN"
  printf 'API_FQDN=%s\n' "$API_FQDN"
  printf 'SHARED_HOST_ROUTING=%s\n' "$SHARED_HOST_ROUTING"
  printf 'LETSENCRYPT_EMAIL=%s\n' "$LETSENCRYPT_EMAIL"
  printf 'BUILD_FROM_SOURCE=%s\n' "$BUILD_FROM_SOURCE"
  printf 'CONTAINER_ENGINE=%s\n' "$ENGINE_BIN"
  printf 'SYSTEMD_SERVICE_NAME=%s\n' "$SERVICE_NAME"
  printf 'MANAGEMENT_SCRIPT_BASE_URL=%s\n' "$SCRIPT_BASE_URL"
  printf '\n'
  printf 'BACKEND_IMAGE=%s\n' "$BACKEND_IMAGE"
  printf 'FRONTEND_IMAGE=%s\n' "$FRONTEND_IMAGE"
  printf 'BACKEND_REF=%s\n' "$BACKEND_REF"
  printf 'FRONTEND_REF=%s\n' "$FRONTEND_REF"
  printf 'BACKEND_REPO=%s\n' "$BACKEND_REPO"
  printf 'FRONTEND_REPO=%s\n' "$FRONTEND_REPO"
  printf 'POSTGRES_IMAGE=%s\n' "$POSTGRES_IMAGE"
  printf 'VALKEY_IMAGE=%s\n' "$VALKEY_IMAGE"
  printf 'CADDY_IMAGE=%s\n' "$CADDY_IMAGE"
  printf 'MONITORING_ENABLED=%s\n' "$MONITORING_ENABLED"
  if [[ "$MONITORING_ENABLED" == "true" || -d "$INSTALL_DIR/monitoring" ||
    -n "$GRAFANA_ADMIN_PASSWORD$GRAFANA_SECRET_KEY$PROMETHEUS_PASSWORD" ]]; then
    hubuum_monitoring_env
  fi
  printf 'DATABASE_MANAGED=%s\n' "$DATABASE_MANAGED"
  printf 'POSTGRES_DB=hubuum\n'
  printf 'POSTGRES_USER=hubuum\n'
  printf 'POSTGRES_PASSWORD=%s\n' "$POSTGRES_PASSWORD"
  printf 'POSTGRES_MIGRATOR_PASSWORD=%s\n' "$POSTGRES_MIGRATOR_PASSWORD"
  printf 'POSTGRES_RUNTIME_PASSWORD=%s\n' "$POSTGRES_RUNTIME_PASSWORD"
  printf '\n'
  printf 'HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF=%s\n' "$runtime_key_ref"
  printf '%s\n' "$runtime_key_lines"
  printf 'HUBUUM_DATABASE_ROLE_MODE=%s\n' "$DATABASE_ROLE_MODE"
  printf 'HUBUUM_DATABASE_URL=%s\n' "$(quote_env "$HUBUUM_DATABASE_URL")"
  printf 'HUBUUM_MIGRATION_DATABASE_URL=%s\n' "$(quote_env "$HUBUUM_MIGRATION_DATABASE_URL")"
  printf 'HUBUUM_DATABASE_OWNER_ROLE=hubuum_owner\n'
  printf 'HUBUUM_DATABASE_MIGRATOR_ROLE=hubuum_migrator\n'
  printf 'HUBUUM_DATABASE_RUNTIME_ROLE=hubuum_runtime\n'
  printf 'HUBUUM_DATABASE_PRIVILEGE_MODE=%s\n' "$HUBUUM_DATABASE_PRIVILEGE_MODE"
  printf 'HUBUUM_BIND_IP=0.0.0.0\n'
  printf 'HUBUUM_BIND_PORT=%s\n' "$API_PORT"
  printf 'HUBUUM_LOG_LEVEL=info\n'
  printf 'HUBUUM_TOKEN_HASH_KEY=%s\n' "$HUBUUM_TOKEN_HASH_KEY"
  printf 'METRICS_ALLOW_CIDR=%s\n' "$METRICS_ALLOW_CIDR"
  printf 'HUBUUM_CLIENT_ALLOWLIST=%s\n' "$NETWORK_SUBNET"
  printf 'HUBUUM_TRUST_IP_HEADERS=false\n'
  printf 'HUBUUM_TOKEN_LIFETIME_HOURS=24\n'
  printf 'HUBUUM_MAX_TOKEN_LIFETIME_HOURS=8760\n'
  printf 'HUBUUM_TOKEN_RETENTION_PURGE_ENABLED=true\n'
  printf 'HUBUUM_TOKEN_RETENTION_DAYS=30\n'
  printf 'HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS=3600\n'
  printf 'HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE=1000\n'
  printf 'HUBUUM_DEFAULT_PAGE_LIMIT=100\n'
  printf 'HUBUUM_MAX_PAGE_LIMIT=250\n'
  printf 'HUBUUM_SCHEMA_MAX_BYTES=65536\n'
  printf 'HUBUUM_SCHEMA_MAX_EXPANDED_WORK=16384\n'
  printf 'HUBUUM_SCHEMA_MAX_INSTANCE_BYTES=2097152\n'
  printf 'HUBUUM_SCHEMA_MAX_INSTANCE_WORK=268435456\n'
  printf 'HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS=5\n'
  # Requests reach the API from the shared Caddy/frontend container address, so
  # per-IP and per-subnet budgets would lock out every user at once. Keep the
  # per-account scopes and disable only the scopes that cannot see real clients.
  printf 'HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP=0\n'
  printf 'HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET=0\n'
  printf 'HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS=300\n'
  printf 'HUBUUM_LOGIN_RATE_LIMIT_BACKEND=%s\n' "$LOGIN_RATE_LIMIT_BACKEND"
  printf 'HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL=redis://valkey:6379/1\n'
  printf 'HUBUUM_AUTH_CONFIG_HOST_PATH=%s\n' "$(quote_env "$AUTH_CONFIG_HOST_PATH")"
  printf 'HUBUUM_AUTH_CONFIG_PATH=%s\n' "$AUTH_CONFIG_CONTAINER_PATH"
  printf '\n'
  if [[ -n "$auth_env_lines" ]]; then
    printf '%s\n' "$auth_env_lines"
  fi
  printf 'BACKEND_BASE_URL=http://caddy:8081\n'
  printf 'VALKEY_URL=redis://valkey:6379/0\n'
  printf 'SESSION_TTL_SECONDS=28800\n'
  printf 'SESSION_PREFIX=hubuum:sess:\n'
  printf 'NEXT_PUBLIC_APP_NAME=%s\n' "$(quote_env "Hubuum Console")"
}

merge_missing_env_values() {
  local generated_env="$1"
  local temporary
  local key
  local line
  local wrote_header="false"

  # Honor explicit image choices while retaining operator-managed settings.
  temporary="$(mktemp "${ENV_FILE}.XXXXXX")"
  while IFS= read -r line || [[ -n "$line" ]]; do
    key="${line%%=*}"
    if [[ "$key" == "BACKEND_IMAGE" || "$key" == "FRONTEND_IMAGE" ||
      "$key" == "METRICS_ALLOW_CIDR" || "$key" == "POSTGRES_IMAGE" || "$key" == "VALKEY_IMAGE" || "$key" == "CADDY_IMAGE" ||
      "$key" == "MONITORING_ENABLED" || "$key" == "MONITORING_ASSETS_REF" ||
      "$key" == "PROMETHEUS_IMAGE" || "$key" == "GRAFANA_IMAGE" ]] && arg_was_set "$key"; then
      line="${key}=${!key}"
    elif [[ "$key" == "MANAGEMENT_SCRIPT_BASE_URL" ]] && arg_was_set SCRIPT_BASE_URL; then
      line="$key=$SCRIPT_BASE_URL"
    elif [[ "$key" == "HUBUUM_AUTH_CONFIG_HOST_PATH" ]] && arg_was_set AUTH_CONFIG_HOST_PATH; then
      line="$key=$(quote_env "$AUTH_CONFIG_HOST_PATH")"
    elif [[ "$key" == "HUBUUM_DATABASE_URL" || "$key" == "HUBUUM_MIGRATION_DATABASE_URL" ]] &&
         [[ "$DATABASE_MANAGED" == "true" && "$(read_env_value "$key")" == "${!key%\?sslmode=disable}" ]]; then
      # Only upgrade the exact old managed URL, never an operator-supplied DSN.
      line="$key=$(quote_env "${!key}")"
    elif [[ "$key" == "MONITORING_HOST" && "$MONITORING_ENABLED" == "true" ]]; then
      line="MONITORING_HOST=${MONITORING_HOST}"
    fi
    printf '%s\n' "$line"
  done < "$ENV_FILE" > "$temporary"

  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ "$line" == [A-Z0-9_]*=* ]] || continue
    key="${line%%=*}"
    if ! grep -q "^${key}=" "$temporary"; then
      if [[ "$wrote_header" == "false" ]]; then
        printf '\n# Defaults added by deployment configuration refresh\n' >> "$temporary"
        wrote_header="true"
      fi
      printf '%s\n' "$line" >> "$temporary"
    fi
  done < "$generated_env"
  mv "$temporary" "$ENV_FILE"
}

if [[ "$ACTION" == "refresh-config" ]]; then
  GENERATED_ENV_TEMP="$(mktemp "$INSTALL_DIR/.env.generated.XXXXXX")"
  write_deployment_env > "$GENERATED_ENV_TEMP"
  merge_missing_env_values "$GENERATED_ENV_TEMP"
  rm -f "$GENERATED_ENV_TEMP"
else
  # Credentials must never be briefly created with the caller's public umask.
  [[ -f "$ENV_FILE" ]] || install -m 0600 /dev/null "$ENV_FILE"
  write_deployment_env > "$ENV_FILE"
fi

chmod 0600 "$ENV_FILE"

DATABASE_ROLE_PASSWORD_SCRIPT="$INSTALL_DIR/set-database-role-passwords.sh"
cat > "$DATABASE_ROLE_PASSWORD_SCRIPT" <<'EOF'
#!/bin/sh
set -eu

: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"

case "${HUBUUM_DATABASE_ROLE_MODE:-single}" in
  single) exit 0 ;;
  split) ;;
  *) echo "HUBUUM_DATABASE_ROLE_MODE must be single or split" >&2; exit 1 ;;
esac

: "${POSTGRES_MIGRATOR_PASSWORD:?POSTGRES_MIGRATOR_PASSWORD is required}"
: "${POSTGRES_RUNTIME_PASSWORD:?POSTGRES_RUNTIME_PASSWORD is required}"

PGHOST=postgres PGPASSWORD="$POSTGRES_PASSWORD" psql --set ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  --set migrator_password="$POSTGRES_MIGRATOR_PASSWORD" \
  --set runtime_password="$POSTGRES_RUNTIME_PASSWORD" <<'SQL'
ALTER ROLE hubuum_migrator PASSWORD :'migrator_password';
ALTER ROLE hubuum_runtime PASSWORD :'runtime_password';
SQL
EOF
chmod 0755 "$DATABASE_ROLE_PASSWORD_SCRIPT"

CADDYFILE_TEMP="$(mktemp "$INSTALL_DIR/.Caddyfile.XXXXXX")"
cat > "$CADDYFILE_TEMP" <<EOF
{
	email ${LETSENCRYPT_EMAIL}
}

(api_proxy) {
	# The server owns the runtime-configurable scrape path. Signal a denial
	# on every ordinary proxied request from outside the scraper networks.
	@outside_scrape_network not remote_ip ${METRICS_REMOTE_IPS}
	request_header @outside_scrape_network X-Hubuum-Deny-Metrics 1
	reverse_proxy hubuum-api:${API_PORT} hubuum-api-standby:${API_PORT} {
		health_uri /readyz
		health_interval 5s
		health_timeout 3s
		fail_duration 30s
		max_fails 1
		lb_try_duration 5s
		lb_try_interval 250ms
		stream_close_delay 5m
	}
}

(metrics_primary_proxy) {
	reverse_proxy hubuum-api:${API_PORT}
}

(metrics_standby_proxy) {
	reverse_proxy hubuum-api-standby:${API_PORT}
}
EOF

# Metrics are unauthenticated Prometheus output. Restrict them to the container
# network by default so the public hostnames do not disclose build metadata,
# inventory counts, or template names.
append_metrics_routes() {
  local primary_path="$1"
  local standby_path="$2"
  cat <<EOF
	handle ${primary_path} {
		@metrics_denied not remote_ip ${METRICS_REMOTE_IPS}
		respond @metrics_denied 404
		rewrite * /metrics
		import metrics_primary_proxy
	}

	handle ${standby_path} {
		@metrics_denied not remote_ip ${METRICS_REMOTE_IPS}
		respond @metrics_denied 404
		rewrite * /metrics
		import metrics_standby_proxy
	}
EOF
}

if [[ "$MONITORING_ENABLED" == "true" ]]; then
  hubuum_monitoring_caddy >> "$CADDYFILE_TEMP"
fi

if [[ "$MODE" == "all" ]]; then
  cat >> "$CADDYFILE_TEMP" <<'EOF'
(web_proxy) {
	reverse_proxy hubuum-web:3000 hubuum-web-standby:3000 {
		health_uri /
		health_status 2xx
		health_follow_redirects
		health_interval 5s
		health_timeout 3s
		fail_duration 30s
		max_fails 1
		lb_try_duration 5s
		lb_try_interval 250ms
		stream_close_delay 5m
	}
}

:8081 {
	import api_proxy
}
EOF
fi

if [[ "$MODE" == "all" && -z "$SHARED_HOST_ROUTING" ]]; then
  cat >> "$CADDYFILE_TEMP" <<EOF
${WEB_FQDN} {
	encode zstd gzip
	${MONITORING_CADDY_IMPORT}
	handle {
		import web_proxy
	}
}

${API_FQDN} {
	encode zstd gzip

$(append_metrics_routes "/metrics" "/metrics/standby")
	handle {
		import api_proxy
	}
}
EOF
elif [[ "$MODE" == "all" && "$SHARED_HOST_ROUTING" == "bff" ]]; then
  cat >> "$CADDYFILE_TEMP" <<EOF
${WEB_FQDN} {
	encode zstd gzip
	${MONITORING_CADDY_IMPORT}
	handle {
		import web_proxy
	}
}
EOF
elif [[ "$MODE" == "all" && "$SHARED_HOST_ROUTING" == "direct" ]]; then
  cat >> "$CADDYFILE_TEMP" <<EOF
${WEB_FQDN} {
	encode zstd gzip
	${MONITORING_CADDY_IMPORT}

	@backend path /api/v0* /api/v1* /api-doc* /swagger-ui*
	handle @backend {
		import api_proxy
	}

$(append_metrics_routes "/metrics" "/metrics/standby")
	handle {
		import web_proxy
	}
}
EOF
elif [[ "$MODE" == "all" && "$SHARED_HOST_ROUTING" == "prefixed" ]]; then
  cat >> "$CADDYFILE_TEMP" <<EOF
${WEB_FQDN} {
	encode zstd gzip
	${MONITORING_CADDY_IMPORT}

	handle /hubuum-api {
		redir * /hubuum-api/
	}

$(append_metrics_routes "/hubuum-api/metrics" "/hubuum-api/metrics/standby")
	handle_path /hubuum-api/* {
		import api_proxy
	}

	handle {
		import web_proxy
	}
}
EOF
else
  cat >> "$CADDYFILE_TEMP" <<EOF
${API_FQDN} {
	encode zstd gzip
	${MONITORING_CADDY_IMPORT}

$(append_metrics_routes "/metrics" "/metrics/standby")
	handle {
		import api_proxy
	}
}
EOF
fi

# Caddy bind-mounts this file directly. Preserve an existing destination inode
# so a running container sees the new contents when hubuum_reload_caddy reads
# /etc/caddy/Caddyfile on Linux.
cp "$CADDYFILE_TEMP" "$INSTALL_DIR/Caddyfile"
chmod 0644 "$INSTALL_DIR/Caddyfile"
rm -f "$CADDYFILE_TEMP"

cat > "$INSTALL_DIR/compose.yml" <<'EOF'
services:
EOF

if [[ "$DATABASE_MANAGED" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  postgres:
    image: ${POSTGRES_IMAGE}
    container_name: hubuum-postgres
    restart: unless-stopped
    environment:
      POSTGRES_DB: ${POSTGRES_DB}
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      HUBUUM_DATABASE_ROLE_MODE: ${HUBUUM_DATABASE_ROLE_MODE}
      POSTGRES_MIGRATOR_PASSWORD: ${POSTGRES_MIGRATOR_PASSWORD}
      POSTGRES_RUNTIME_PASSWORD: ${POSTGRES_RUNTIME_PASSWORD}
      PGUSER: ${POSTGRES_USER}
      # Keep the existing volume layout explicit across PostgreSQL image defaults.
      PGDATA: /var/lib/postgresql/data
    # Override PostgreSQL 18's parent VOLUME so uninstall cannot orphan it.
    # Database contents remain in the named volume mounted below.
    tmpfs:
      - /var/lib/postgresql:size=16m,mode=1777
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./set-database-role-passwords.sh:/usr/local/bin/hubuum-set-database-role-passwords:ro
    networks:
      - hubuum_net
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}"]
      interval: 10s
      timeout: 5s
      retries: 10

EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  hubuum-migrate:
    profiles: ["administration"]
EOF

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    build:
      context: ./src/hubuum
    image: local/hubuum-api:single-host
EOF
else
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    image: ${BACKEND_IMAGE}
EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    entrypoint: /usr/local/bin/hubuum-admin
    read_only: true
    volumes:
      - backup_spool:/tmp
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    environment:
      HUBUUM_DATABASE_ROLE_MODE: ${HUBUUM_DATABASE_ROLE_MODE}
      HUBUUM_DATABASE_URL: ${HUBUUM_DATABASE_URL}
      HUBUUM_SCHEMA_MAX_BYTES: ${HUBUUM_SCHEMA_MAX_BYTES:-65536}
      HUBUUM_SCHEMA_MAX_EXPANDED_WORK: ${HUBUUM_SCHEMA_MAX_EXPANDED_WORK:-16384}
      HUBUUM_SCHEMA_MAX_INSTANCE_BYTES: ${HUBUUM_SCHEMA_MAX_INSTANCE_BYTES:-2097152}
      HUBUUM_SCHEMA_MAX_INSTANCE_WORK: ${HUBUUM_SCHEMA_MAX_INSTANCE_WORK:-268435456}
      HUBUUM_MIGRATION_DATABASE_URL: ${HUBUUM_MIGRATION_DATABASE_URL}
      HUBUUM_DATABASE_OWNER_ROLE: ${HUBUUM_DATABASE_OWNER_ROLE}
      HUBUUM_DATABASE_MIGRATOR_ROLE: ${HUBUUM_DATABASE_MIGRATOR_ROLE}
      HUBUUM_DATABASE_RUNTIME_ROLE: ${HUBUUM_DATABASE_RUNTIME_ROLE}
    networks:
      - hubuum_net

EOF

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  hubuum-restore-executor:
EOF

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    build:
      context: ./src/hubuum
    image: local/hubuum-api:single-host
EOF
else
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    image: ${BACKEND_IMAGE}
EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    container_name: hubuum-restore-executor
    restart: unless-stopped
    entrypoint: /usr/local/bin/hubuum-admin
    command: ["--restore-executor"]
    # This supervised process has no HTTP listener; its exit/restart is its
    # liveness signal, as with the server's worker-only runtime role.
    healthcheck:
      test: ["CMD-SHELL", "kill -0 1"]
      interval: 5s
      timeout: 3s
      retries: 3
    read_only: true
    volumes:
      - backup_spool:/tmp
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    environment:
      HUBUUM_DATABASE_ROLE_MODE: ${HUBUUM_DATABASE_ROLE_MODE}
      HUBUUM_DATABASE_URL: ${HUBUUM_DATABASE_URL}
      HUBUUM_SCHEMA_MAX_BYTES: ${HUBUUM_SCHEMA_MAX_BYTES:-65536}
      HUBUUM_SCHEMA_MAX_EXPANDED_WORK: ${HUBUUM_SCHEMA_MAX_EXPANDED_WORK:-16384}
      HUBUUM_SCHEMA_MAX_INSTANCE_BYTES: ${HUBUUM_SCHEMA_MAX_INSTANCE_BYTES:-2097152}
      HUBUUM_SCHEMA_MAX_INSTANCE_WORK: ${HUBUUM_SCHEMA_MAX_INSTANCE_WORK:-268435456}
      HUBUUM_MIGRATION_DATABASE_URL: ${HUBUUM_MIGRATION_DATABASE_URL}
      HUBUUM_DATABASE_OWNER_ROLE: ${HUBUUM_DATABASE_OWNER_ROLE}
      HUBUUM_DATABASE_MIGRATOR_ROLE: ${HUBUUM_DATABASE_MIGRATOR_ROLE}
      HUBUUM_DATABASE_RUNTIME_ROLE: ${HUBUUM_DATABASE_RUNTIME_ROLE}
    networks:
      - hubuum_net

EOF

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  hubuum-api: &hubuum-api
EOF

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    build:
      context: ./src/hubuum
    image: local/hubuum-api:single-host
EOF
else
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    image: ${BACKEND_IMAGE}
EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    container_name: hubuum-api
    restart: unless-stopped
    read_only: true
    cap_drop:
      - ALL
    security_opt:
      - no-new-privileges:true
    # Allow Actix request draining and the separately bounded worker shutdown.
    stop_grace_period: 75s
    environment:
      HUBUUM_BIND_IP: ${HUBUUM_BIND_IP}
      HUBUUM_BIND_PORT: ${HUBUUM_BIND_PORT}
      HUBUUM_DATABASE_ROLE_MODE: ${HUBUUM_DATABASE_ROLE_MODE}
      HUBUUM_DATABASE_URL: ${HUBUUM_DATABASE_URL}
      HUBUUM_SCHEMA_MAX_BYTES: ${HUBUUM_SCHEMA_MAX_BYTES:-65536}
      HUBUUM_SCHEMA_MAX_EXPANDED_WORK: ${HUBUUM_SCHEMA_MAX_EXPANDED_WORK:-16384}
      HUBUUM_SCHEMA_MAX_INSTANCE_BYTES: ${HUBUUM_SCHEMA_MAX_INSTANCE_BYTES:-2097152}
      HUBUUM_SCHEMA_MAX_INSTANCE_WORK: ${HUBUUM_SCHEMA_MAX_INSTANCE_WORK:-268435456}
      HUBUUM_DATABASE_OWNER_ROLE: ${HUBUUM_DATABASE_OWNER_ROLE}
      HUBUUM_DATABASE_MIGRATOR_ROLE: ${HUBUUM_DATABASE_MIGRATOR_ROLE}
      HUBUUM_DATABASE_RUNTIME_ROLE: ${HUBUUM_DATABASE_RUNTIME_ROLE}
      HUBUUM_DATABASE_PRIVILEGE_MODE: ${HUBUUM_DATABASE_PRIVILEGE_MODE}
      HUBUUM_LOG_LEVEL: ${HUBUUM_LOG_LEVEL}
      HUBUUM_TOKEN_HASH_KEY: ${HUBUUM_TOKEN_HASH_KEY}
      HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF: ${HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF}
EOF
while IFS='=' read -r runtime_key_name _; do
  printf '      %s: ${%s}\n' "$runtime_key_name" "$runtime_key_name" >> "$INSTALL_DIR/compose.yml"
done <<< "$runtime_key_lines"
cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
      HUBUUM_CLIENT_ALLOWLIST: ${HUBUUM_CLIENT_ALLOWLIST}
      HUBUUM_TRUST_IP_HEADERS: ${HUBUUM_TRUST_IP_HEADERS}
      HUBUUM_TOKEN_LIFETIME_HOURS: ${HUBUUM_TOKEN_LIFETIME_HOURS}
      HUBUUM_MAX_TOKEN_LIFETIME_HOURS: ${HUBUUM_MAX_TOKEN_LIFETIME_HOURS}
      HUBUUM_TOKEN_RETENTION_PURGE_ENABLED: ${HUBUUM_TOKEN_RETENTION_PURGE_ENABLED}
      HUBUUM_TOKEN_RETENTION_DAYS: ${HUBUUM_TOKEN_RETENTION_DAYS}
      HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS: ${HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS}
      HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE: ${HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE}
      HUBUUM_DEFAULT_PAGE_LIMIT: ${HUBUUM_DEFAULT_PAGE_LIMIT}
      HUBUUM_MAX_PAGE_LIMIT: ${HUBUUM_MAX_PAGE_LIMIT}
      HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS: ${HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS}
      HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP: ${HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP:-0}
      HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET: ${HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET:-0}
      HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS: ${HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS}
      HUBUUM_LOGIN_RATE_LIMIT_BACKEND: ${HUBUUM_LOGIN_RATE_LIMIT_BACKEND}
      HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL: ${HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL}
      HUBUUM_AUTH_BROWSER:
      HUBUUM_AUTH_RUNTIME_ALLOW_PRIVATE_TARGETS:
      HUBUUM_AUTH_RUNTIME_LOCKED_PROVIDERS:
      HUBUUM_AUTH_CONFIG_PATH: ${HUBUUM_AUTH_CONFIG_PATH}
      HUBUUM_METRICS_ENABLED: ${HUBUUM_METRICS_ENABLED:-true}
    volumes:
      - backup_spool:/tmp
      - type: bind
        source: "${HUBUUM_AUTH_CONFIG_HOST_PATH}"
        target: "${HUBUUM_AUTH_CONFIG_PATH}"
        read_only: true
EOF

if [[ "$DATABASE_MANAGED" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    depends_on:
      postgres:
        condition: service_healthy
EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    expose:
      - "${HUBUUM_BIND_PORT}"
    networks:
      - hubuum_net
    healthcheck:
      test: ["CMD-SHELL", "wget --quiet --output-document=/dev/null http://127.0.0.1:${HUBUUM_BIND_PORT}/readyz"]
      interval: 5s
      timeout: 3s
      retries: 36

  hubuum-api-standby:
    <<: *hubuum-api
    container_name: hubuum-api-standby
    command: ["--runtime-role", "api"]
EOF

if [[ "$MODE" == "all" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'

  valkey:
    image: ${VALKEY_IMAGE}
    container_name: hubuum-valkey
    restart: unless-stopped
    command: ["valkey-server", "--appendonly", "yes"]
    volumes:
      - valkey_data:/data
    networks:
      - hubuum_net
    healthcheck:
      test: ["CMD", "valkey-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 10

  hubuum-web: &hubuum-web
EOF

  if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
    cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    build:
      context: ./src/hubuum-frontend
    image: local/hubuum-web:single-host
EOF
  else
    cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    image: ${FRONTEND_IMAGE}
EOF
  fi

  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    container_name: hubuum-web
    restart: unless-stopped
    stop_grace_period: 30s
    environment:
      NODE_ENV: production
      PORT: 3000
      HOSTNAME: 0.0.0.0
      BACKEND_BASE_URL: ${BACKEND_BASE_URL}
      AUTH_BROWSER_ORIGIN:
      AUTH_BFF_RETURN_TARGET_ID:
      VALKEY_URL: ${VALKEY_URL}
      SESSION_TTL_SECONDS: ${SESSION_TTL_SECONDS}
      SESSION_PREFIX: ${SESSION_PREFIX}
      NEXT_PUBLIC_APP_NAME: ${NEXT_PUBLIC_APP_NAME}
    depends_on:
      valkey:
        condition: service_healthy
    expose:
      - "3000"
    networks:
      - hubuum_net
    healthcheck:
      test: ["CMD", "node", "-e", "fetch('http://127.0.0.1:3000/').then(response => { if (!response.ok) process.exit(1) }).catch(() => process.exit(1))"]
      interval: 5s
      timeout: 3s
      retries: 36

  hubuum-web-standby:
    <<: *hubuum-web
    container_name: hubuum-web-standby
EOF
fi

if [[ "$MONITORING_ENABLED" == "true" ]]; then
  hubuum_monitoring_compose >> "$INSTALL_DIR/compose.yml"
fi

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'

  caddy:
    image: ${CADDY_IMAGE}
    container_name: hubuum-caddy
    restart: unless-stopped
    ports:
      - "80:80"
      - "443:443"
    volumes:
      - ./Caddyfile:/etc/caddy/Caddyfile:ro,z
      - caddy_data:/data
      - caddy_config:/config
EOF

cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
    networks:
      - hubuum_net

volumes:
  backup_spool:
EOF

if [[ "$DATABASE_MANAGED" == "true" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  postgres_data:
EOF
fi

if [[ "$MODE" == "all" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  valkey_data:
EOF
fi

# Keep volume declarations after monitoring is disabled so --purge can still
# remove the retained data. Ordinary stop/uninstall never remove these volumes.
if [[ -d "$INSTALL_DIR/monitoring" ]]; then
  cat >> "$INSTALL_DIR/compose.yml" <<'EOF'
  prometheus_data:
  grafana_data:
EOF
fi

cat >> "$INSTALL_DIR/compose.yml" <<EOF
  caddy_data:
  caddy_config:

networks:
  hubuum_net:
    driver: bridge
    ipam:
      config:
        - subnet: ${NETWORK_SUBNET}
EOF

cd "$INSTALL_DIR"

if [[ "$ACTION" == "refresh-config" ]]; then
  echo "Refreshed Hubuum deployment files and management scripts."
  exit 0
fi

if [[ "$PULL" == "true" ]]; then
  PULL_SERVICES=(caddy)
  [[ "$BUILD_FROM_SOURCE" != "true" ]] && PULL_SERVICES+=(hubuum-api)
  [[ "$BUILD_FROM_SOURCE" != "true" && "$MODE" == "all" ]] && PULL_SERVICES+=(hubuum-web)
  [[ "$DATABASE_MANAGED" == "true" ]] && PULL_SERVICES+=(postgres)
  [[ "$MODE" == "all" ]] && PULL_SERVICES+=(valkey)
  [[ "$MONITORING_ENABLED" == "true" ]] && PULL_SERVICES+=(prometheus grafana)
  "${COMPOSE_CMD[@]}" pull "${PULL_SERVICES[@]}"
fi

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  "${COMPOSE_CMD[@]}" build --pull
fi

install_systemd_unit() {
  local unit_path="/etc/systemd/system/${SERVICE_NAME}.service"

  cat > "$unit_path" <<EOF
[Unit]
Description=Hubuum container stack
Wants=network-online.target
After=network-online.target docker.service podman.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=${INSTALL_DIR}
Environment=PODMAN_COMPOSE_WARNING_LOGS=false
ExecStart=${ENGINE_PATH} compose --env-file .env -f compose.yml up -d
ExecStop=${ENGINE_PATH} compose --env-file .env -f compose.yml down
TimeoutStartSec=0
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
EOF

  systemctl daemon-reload
  systemctl enable "$SERVICE_NAME"
}

SYSTEMD_STATUS="not installed"
if [[ "$INSTALL_SYSTEMD" == "true" && -d /run/systemd/system && "$(command -v systemctl || true)" ]]; then
  install_systemd_unit
  SYSTEMD_STATUS="enabled as ${SERVICE_NAME}.service"
elif [[ "$INSTALL_SYSTEMD" == "true" ]]; then
  SYSTEMD_STATUS="skipped; systemd is not available"
fi

# shellcheck source=scripts/single-host-rollout.sh
source "$INSTALL_DIR/single-host-rollout.sh"
INSTALL_MODE="$MODE"
hubuum_rollout

if [[ "$MONITORING_ENABLED" == "true" ]]; then
  hubuum_monitoring_summary
fi

if [[ "$SYSTEMD_STATUS" == enabled* ]]; then
  # Mark the oneshot unit active without restarting the already-rolled stack.
  systemctl start "$SERVICE_NAME"
fi

cat <<EOF

Hubuum ${MODE} stack started.

Container engine:
  ${ENGINE_BIN} compose

Boot service:
  ${SYSTEMD_STATUS}

Image source:
  $([[ "$BUILD_FROM_SOURCE" == "true" ]] && printf 'local source builds' || printf 'published container images')

Authentication config:
  ${AUTH_CONFIG_HOST_PATH} (mounted read-only at ${AUTH_CONFIG_CONTAINER_PATH})

Backend API:
EOF

if [[ "$MODE" == "all" && "$SHARED_HOST_ROUTING" == "prefixed" ]]; then
  cat <<EOF
  https://${API_FQDN}/hubuum-api/
EOF
elif [[ "$MODE" == "all" && "$SHARED_HOST_ROUTING" == "bff" ]]; then
  cat <<EOF
  https://${API_FQDN} via frontend BFF routes
EOF
else
  cat <<EOF
  https://${API_FQDN}
EOF
fi

if [[ "$MODE" == "all" ]]; then
  cat <<EOF

Frontend:
  https://${WEB_FQDN}
EOF
fi

cat <<EOF

Useful commands:
  cd ${INSTALL_DIR}
  ./update-single-host.sh
  ${ENGINE_BIN} compose --env-file .env -f compose.yml ps
  ${ENGINE_BIN} compose --env-file .env -f compose.yml logs -f hubuum-api
EOF

if [[ "$MODE" == "all" ]]; then
  cat <<EOF
  ${ENGINE_BIN} compose --env-file .env -f compose.yml logs -f hubuum-web
EOF
fi

cat <<EOF

Important:
  Make sure DNS for ${API_FQDN} points to this host.
EOF

if [[ "$MODE" == "all" && "$WEB_FQDN" != "$API_FQDN" ]]; then
  cat <<EOF
  Make sure DNS for ${WEB_FQDN} points to this host.
EOF
fi

cat <<'EOF'
  Make sure inbound TCP 80 and 443 are open.
  The first admin password is not logged; use hubuum-admin in the API container to reset it.
EOF
