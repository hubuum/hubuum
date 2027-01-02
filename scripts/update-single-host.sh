#!/usr/bin/env bash
set -Eeuo pipefail

INSTALL_DIR="/opt/hubuum"
ENGINE="auto"
SERVICE_NAME=""
USE_SYSTEMD="true"
AUTH_CONFIG_HOST_PATH=""
IMAGE_TAG=""
INSTALLER_SHA256=""
REFRESH_ARGS=()
BACKEND_TAG=""
FRONTEND_TAG=""
MONITORING_ARGS=()
DEFAULT_MANAGEMENT_SCRIPT_BASE_URL="https://raw.githubusercontent.com/hubuum/hubuum/main/scripts"

usage() {
  cat <<'EOF'
Usage:
  update-single-host.sh [--dir /opt/hubuum] [--engine auto|docker|podman]

Options:
  --dir PATH              Install directory. Default: /opt/hubuum
  --engine ENGINE         Container engine: auto, docker, or podman. Default: auto
  --installer-sha256 HEX  Verify the downloaded release installer before running it
  --tag TAG               Set and remember the tag for both app images
  --server-tag TAG        Backend tag, overriding --tag (alias: --backend-tag)
  --frontend-tag TAG      Frontend tag, overriding --tag
  --auth-config PATH      Replace the host auth-provider TOML path before rolling the replicas
  --monitoring            Enable the shared Prometheus/Grafana operator package
  --monitoring-ref REF    Operator-package Git ref for custom backend images
  --prometheus-image IMAGE
                          Replace and remember the monitoring image
  --grafana-image IMAGE   Replace and remember the monitoring image
  --service-name NAME     systemd service name. Defaults to value in .env or hubuum
  --no-systemd            Retained for compatibility; rolling updates always use Compose directly
  -h, --help              Show this help

Without tag options, updates reuse the image choices saved in .env.
Tag options keep the configured image repository and replace any tag or digest.
Tag options apply only to published images, not source builds.
Offline migrations require downtime. Stop writers and retain old configuration
and binaries. The command hubuum-admin --revert-class-ownership undoes only
class ownership. Never start v0.0.25 on a database with lifecycle migrations.
Follow the release recovery instructions and verify the schema before restart.
EOF
}

die() {
  echo "ERROR: $*" >&2
  exit 1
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

while [[ $# -gt 0 ]]; do
  case "$1" in
    --installer-sha256)
      [[ "${2:-}" =~ ^[0-9a-f]{64}$ ]] || die "--installer-sha256 requires a lowercase SHA-256 digest"
      INSTALLER_SHA256="$2"; shift 2 ;;
    --dir) INSTALL_DIR="$2"; shift 2 ;;
    --engine) ENGINE="$2"; shift 2 ;;
    --tag) validate_image_tag "$1" "${2:-}"; IMAGE_TAG="$2"; shift 2 ;;
    --server-tag|--backend-tag) validate_image_tag "$1" "${2:-}"; BACKEND_TAG="$2"; shift 2 ;;
    --frontend-tag) validate_image_tag "$1" "${2:-}"; FRONTEND_TAG="$2"; shift 2 ;;
    --auth-config) AUTH_CONFIG_HOST_PATH="$2"; shift 2 ;;
    --monitoring) MONITORING_ARGS+=("$1"); shift ;;
    --monitoring-ref|--prometheus-image|--grafana-image) MONITORING_ARGS+=("$1" "$2"); shift 2 ;;
    --service-name) SERVICE_NAME="$2"; shift 2 ;;
    --no-systemd) USE_SYSTEMD="false"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage; exit 2 ;;
  esac
done

[[ "$ENGINE" == "auto" || "$ENGINE" == "docker" || "$ENGINE" == "podman" ]] || die "--engine must be auto, docker, or podman"

if [[ "$EUID" -ne 0 ]]; then
  die "run as root, or via sudo"
fi

ENV_FILE="$INSTALL_DIR/.env"
[[ -f "$ENV_FILE" ]] || die "missing $ENV_FILE; run install-single-host.sh first"
[[ -f "$INSTALL_DIR/compose.yml" ]] || die "missing $INSTALL_DIR/compose.yml; run install-single-host.sh first"
BUILD_FROM_SOURCE="$(read_env_value BUILD_FROM_SOURCE || printf 'false')"
if [[ -n "$IMAGE_TAG$BACKEND_TAG$FRONTEND_TAG" && "$BUILD_FROM_SOURCE" == "true" ]]; then
  die "image tag options cannot be used with source builds; use --backend-ref and --frontend-ref when installing"
fi
if [[ -n "$AUTH_CONFIG_HOST_PATH" ]]; then
  AUTH_CONFIG_HOST_PATH="$(absolute_config_path "$AUTH_CONFIG_HOST_PATH")"
  REFRESH_ARGS+=(--auth-config "$AUTH_CONFIG_HOST_PATH")
fi

INSTALL_MODE="$(read_env_value INSTALL_MODE || printf 'all')"
DATABASE_MANAGED="$(read_env_value DATABASE_MANAGED || printf 'true')"
DATABASE_ROLE_MODE="$(read_env_value HUBUUM_DATABASE_ROLE_MODE || printf 'single')"
API_PORT="$(read_env_value HUBUUM_BIND_PORT || printf '8080')"
MANAGEMENT_SCRIPT_BASE_URL="$(
  read_env_value MANAGEMENT_SCRIPT_BASE_URL || printf '%s' "$DEFAULT_MANAGEMENT_SCRIPT_BASE_URL"
)"
if [[ -z "$SERVICE_NAME" ]]; then
  SERVICE_NAME="$(read_env_value SYSTEMD_SERVICE_NAME || printf 'hubuum')"
fi
SERVICE_NAME="${SERVICE_NAME%.service}"
if [[ "$ENGINE" == "auto" ]]; then
  ENGINE="$(read_env_value CONTAINER_ENGINE || printf 'auto')"
fi

detect_engine() {
  if [[ "$ENGINE" == "docker" || "$ENGINE" == "auto" ]]; then
    if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
      ENGINE_BIN="docker"
      return 0
    fi

    [[ "$ENGINE" == "auto" ]] || die "docker compose plugin is required"
  fi

  if [[ "$ENGINE" == "podman" || "$ENGINE" == "auto" ]]; then
    if command -v podman >/dev/null 2>&1 && podman compose version >/dev/null 2>&1; then
      ENGINE_BIN="podman"
      return 0
    fi

    [[ "$ENGINE" == "auto" ]] || die "podman compose is required"
  fi

  die "no supported compose engine found; install docker compose or podman compose"
}

update_source_checkout() {
  local dest="$1"

  [[ -d "$dest/.git" ]] || return 0
  git -C "$dest" fetch --tags --prune origin
  git -C "$dest" pull --ff-only || true
}

refresh_deployment_files() {
  local installer
  local installer_temp=""

  if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
    installer="$INSTALL_DIR/src/hubuum/scripts/install-single-host.sh"
    [[ -f "$installer" ]] || die "updated source checkout does not contain scripts/install-single-host.sh"
  else
    command -v curl >/dev/null 2>&1 || die "curl is required to refresh generated deployment files"
    installer_temp="$(mktemp "$INSTALL_DIR/.install-single-host.XXXXXX")"
    if ! curl -fsSL "${MANAGEMENT_SCRIPT_BASE_URL}/install-single-host.sh" -o "$installer_temp"; then
      rm -f "$installer_temp"
      die "could not refresh install-single-host.sh from $MANAGEMENT_SCRIPT_BASE_URL"
    fi
    if [[ -n "$INSTALLER_SHA256" ]] && ! printf '%s  %s\n' "$INSTALLER_SHA256" "$installer_temp" | sha256sum -c - >/dev/null; then
      rm -f "$installer_temp"
      die "release installer checksum mismatch"
    fi
    installer="$installer_temp"
  fi

  if [[ ! -s "$installer" ]] || ! bash -n "$installer"; then
    [[ -z "$installer_temp" ]] || rm -f "$installer_temp"
    die "refreshed install-single-host.sh failed shell syntax validation"
  fi

  if ! bash "$installer" \
    --refresh-config \
    --dir "$INSTALL_DIR" \
    --engine "$ENGINE_BIN" \
    --script-base-url "$MANAGEMENT_SCRIPT_BASE_URL" ${REFRESH_ARGS[@]+"${REFRESH_ARGS[@]}"} ${MONITORING_ARGS[@]+"${MONITORING_ARGS[@]}"}; then
    [[ -z "$installer_temp" ]] || rm -f "$installer_temp"
    die "could not refresh generated deployment files"
  fi
  [[ -z "$installer_temp" ]] || rm -f "$installer_temp"
}

detect_engine
ENGINE_PATH="$(command -v "$ENGINE_BIN")"
if [[ "$ENGINE_BIN" == "podman" ]]; then
  export PODMAN_COMPOSE_WARNING_LOGS=false
fi
COMPOSE_CMD=("$ENGINE_PATH" compose --env-file .env -f compose.yml)

cd "$INSTALL_DIR"

BACKEND_TAG="${BACKEND_TAG:-$IMAGE_TAG}"
FRONTEND_TAG="${FRONTEND_TAG:-$IMAGE_TAG}"
if [[ "$BUILD_FROM_SOURCE" != "true" ]]; then
  saved_image="$(read_env_value BACKEND_IMAGE || true)"
  image_name="${saved_image%%@*}"
  release="$BACKEND_TAG"
  if [[ -z "$release" ]]; then
    if [[ "${image_name##*/}" == *:* ]]; then
      release="${image_name##*:}"
      validate_image_tag BACKEND_IMAGE "$release"
    elif [[ "$saved_image" != *@?*:?* ]]; then
      die "saved BACKEND_IMAGE requires an explicit tag or digest. Select a release with --server-tag vX.Y.Z"
    fi
  fi
  # The migrator, installer and rollout helper must agree on the release.
  if [[ "$release" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9_.-]+)?$ ]]; then
    MANAGEMENT_SCRIPT_BASE_URL="https://raw.githubusercontent.com/hubuum/hubuum/$release/scripts"
  elif [[ "$release" == "latest" ]]; then
    die "select the exact server release with --server-tag vX.Y.Z instead of latest"
  elif [[ "$release" == "main" && -n "$BACKEND_TAG" ]]; then
    MANAGEMENT_SCRIPT_BASE_URL="$DEFAULT_MANAGEMENT_SCRIPT_BASE_URL"
  fi
  [[ -z "$BACKEND_TAG" ]] || REFRESH_ARGS+=(--server-tag "$BACKEND_TAG")
  [[ -z "$FRONTEND_TAG" ]] || REFRESH_ARGS+=(--frontend-tag "$FRONTEND_TAG")
elif [[ -n "$INSTALLER_SHA256" ]]; then
  die "--installer-sha256 only applies to downloaded installers"
fi

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  command -v git >/dev/null 2>&1 || die "git is required for source-build updates"
  update_source_checkout "$INSTALL_DIR/src/hubuum"
  if [[ "$INSTALL_MODE" == "all" ]]; then
    update_source_checkout "$INSTALL_DIR/src/hubuum-frontend"
  fi
fi

refresh_deployment_files
if [[ -n "$BACKEND_TAG" && "$(read_env_value BACKEND_IMAGE)" != *:"$BACKEND_TAG" ]]; then
  die "installer did not select the requested server tag; stopping before rollout"
fi

[[ -f "$INSTALL_DIR/single-host-rollout.sh" ]] || die "configuration refresh did not install single-host-rollout.sh"
grep -q '^  hubuum-api-standby:' "$INSTALL_DIR/compose.yml" || die "refreshed compose.yml does not support rolling updates"
grep -q '^  hubuum-restore-executor:' "$INSTALL_DIR/compose.yml" || die "refreshed compose.yml does not provide the isolated restore executor"
if grep -q 'HUBUUM_AUTH_CONFIG_PATH' "$INSTALL_DIR/compose.yml"; then
  AUTH_CONFIG_HOST_PATH="$(read_env_value HUBUUM_AUTH_CONFIG_HOST_PATH || true)"
  [[ -n "$AUTH_CONFIG_HOST_PATH" ]] || die "HUBUUM_AUTH_CONFIG_HOST_PATH is missing from $ENV_FILE"
  absolute_config_path "$AUTH_CONFIG_HOST_PATH" >/dev/null
fi
DATABASE_ROLE_MODE="$(read_env_value HUBUUM_DATABASE_ROLE_MODE || printf 'single')"
MONITORING_ENABLED="$(read_env_value MONITORING_ENABLED || printf 'false')"

if [[ "$BUILD_FROM_SOURCE" == "true" ]]; then
  PULL_SERVICES=(caddy)
  [[ "$DATABASE_MANAGED" == "true" ]] && PULL_SERVICES+=(postgres)
  [[ "$INSTALL_MODE" == "all" ]] && PULL_SERVICES+=(valkey)
  [[ "$MONITORING_ENABLED" == "true" ]] && PULL_SERVICES+=(prometheus grafana)
  "${COMPOSE_CMD[@]}" pull "${PULL_SERVICES[@]}"
  "${COMPOSE_CMD[@]}" build --pull
else
  "${COMPOSE_CMD[@]}" pull
fi

# shellcheck source=scripts/single-host-rollout.sh
source "$INSTALL_DIR/single-host-rollout.sh"
HUBUUM_ROLLOUT_REQUIRE_PREFLIGHT=true hubuum_rollout

if [[ "$USE_SYSTEMD" == "true" && -d /run/systemd/system && "$(command -v systemctl || true)" ]] && systemctl cat "${SERVICE_NAME}.service" >/dev/null 2>&1; then
  echo "Hubuum rolled via ${ENGINE_BIN} compose; ${SERVICE_NAME}.service remained active"
else
  echo "Hubuum rolled via ${ENGINE_BIN} compose"
fi

if [[ "$MONITORING_ENABLED" == "true" ]]; then
  MONITORING_HOST="$(read_env_value MONITORING_HOST)"
  # shellcheck source=scripts/single-host-monitoring.sh
  source "$INSTALL_DIR/single-host-monitoring.sh"
  hubuum_monitoring_summary
fi
