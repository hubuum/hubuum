#!/usr/bin/env bash

# Shared rolling-update primitives for the single-host installer and updater.
# The caller must define COMPOSE_CMD, ENGINE_PATH, and INSTALL_MODE before
# invoking hubuum_rollout. API_PORT defaults to 8080 and DATABASE_MANAGED
# defaults to true for legacy callers.

API_PORT="${API_PORT:-8080}"

hubuum_all_container_ids() {
  local ps_help
  local -a ps_options=(-q)

  # Older podman-compose includes stopped containers without accepting -a.
  # Detect the provider's option, including when docker is a Podman alias.
  ps_help="$("${COMPOSE_CMD[@]}" ps --help)" || return 1
  [[ "$ps_help" != *"--all"* ]] || ps_options=(-a -q)
  "${COMPOSE_CMD[@]}" ps "${ps_options[@]}"
}

hubuum_application_container_ids() {
  local container_ids container_id service

  container_ids="$(hubuum_all_container_ids)" || return 1
  while IFS= read -r container_id; do
    [[ -n "$container_id" ]] || continue
    service="$("$ENGINE_PATH" inspect \
      --format '{{ index .Config.Labels "com.docker.compose.service" }}' \
      "$container_id")" || return 1
    case "$service" in
      caddy|hubuum-api|hubuum-api-standby|hubuum-restore-executor)
        printf '%s\n' "$container_id"
        ;;
    esac
  done <<< "$container_ids"
}

hubuum_require_positive_seconds() {
  local setting_name="$1"
  local value="$2"

  if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: $setting_name must be a positive integer; got '$value'" >&2
    return 1
  fi
}

hubuum_validate_rollout_timeouts() {
  hubuum_require_positive_seconds \
    "HUBUUM_ROLLOUT_HEALTH_TIMEOUT_SECONDS" \
    "${HUBUUM_ROLLOUT_HEALTH_TIMEOUT_SECONDS:-180}" || return 1
  hubuum_require_positive_seconds \
    "HUBUUM_ROLLOUT_CADDY_TIMEOUT_SECONDS" \
    "${HUBUUM_ROLLOUT_CADDY_TIMEOUT_SECONDS:-180}"
}

hubuum_service_container_id() {
  local service="$1"
  local container_id
  local container_service

  # Older podman-compose releases do not accept a service argument for `ps`,
  # unlike Docker Compose. List this project's containers and select the
  # requested service through the Compose label shared by both providers.
  while IFS= read -r container_id; do
    [[ -n "$container_id" ]] || continue
    container_service="$(
      "$ENGINE_PATH" inspect \
        --format '{{ index .Config.Labels "com.docker.compose.service" }}' \
        "$container_id" 2>/dev/null || true
    )"
    if [[ "$container_service" == "$service" ]]; then
      printf '%s\n' "$container_id"
      return 0
    fi
  done < <("${COMPOSE_CMD[@]}" ps -q)
}

hubuum_service_health() {
  local service="$1"
  local container_id

  container_id="$(hubuum_service_container_id "$service")"
  [[ -n "$container_id" ]] || {
    printf 'missing\n'
    return 0
  }

  "$ENGINE_PATH" inspect \
    --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
    "$container_id" 2>/dev/null || printf 'missing\n'
}

hubuum_wait_for_healthy() {
  local service="$1"
  local timeout_seconds="${2:-180}"
  local deadline
  local health

  hubuum_require_positive_seconds "health timeout" "$timeout_seconds" || return 1
  deadline=$((SECONDS + timeout_seconds))

  while (( SECONDS < deadline )); do
    health="$(hubuum_service_health "$service")"
    case "$health" in
      healthy|running)
        return 0
        ;;
      exited|dead)
        echo "ERROR: $service stopped while waiting for readiness" >&2
        "${COMPOSE_CMD[@]}" logs --tail 100 "$service" >&2 || true
        return 1
        ;;
    esac
    sleep 2
  done

  echo "ERROR: $service did not become healthy within ${timeout_seconds}s" >&2
  "${COMPOSE_CMD[@]}" logs --tail 100 "$service" >&2 || true
  return 1
}

hubuum_wait_for_rollout_health() {
  hubuum_wait_for_healthy "$1" "${HUBUUM_ROLLOUT_HEALTH_TIMEOUT_SECONDS:-180}"
}

hubuum_service_is_healthy() {
  local health

  health="$(hubuum_service_health "$1")"
  [[ "$health" == "healthy" || "$health" == "running" ]]
}

hubuum_ensure_infrastructure_service() {
  local service="$1"

  # Podman may list stopped containers even without `ps --all`.
  case "$(hubuum_service_health "$service")" in
    missing|exited)
      echo "Starting required infrastructure service $service..."
      "${COMPOSE_CMD[@]}" up -d --no-deps --no-recreate "$service" || return 1
      ;;
  esac
  hubuum_wait_for_rollout_health "$service"
}

hubuum_ensure_infrastructure() {
  if [[ "${DATABASE_MANAGED:-true}" == "true" ]]; then
    hubuum_ensure_infrastructure_service postgres || return 1
  fi
  if [[ "$INSTALL_MODE" == "all" ]]; then
    hubuum_ensure_infrastructure_service valkey || return 1
  fi
}

hubuum_roll_service() {
  local service="$1"

  echo "Rolling $service..."
  "${COMPOSE_CMD[@]}" up -d --no-deps --force-recreate "$service"
  hubuum_wait_for_rollout_health "$service"
}

hubuum_caddy_is_running() {
  local container_id
  container_id="$(hubuum_service_container_id caddy)"
  [[ -n "$container_id" && "$("$ENGINE_PATH" inspect --format '{{.State.Running}}' "$container_id")" == true ]]
}

hubuum_probe_published_site() {
  local host="$1" path="$2" phase="$3"
  local response status service
  local -a probe=(curl --disable --noproxy '*' --silent --show-error --max-time 5 --output /dev/null)

  response="$("${probe[@]}" --resolve "$host:80:127.0.0.1" --write-out '%{http_code} %{redirect_url}' \
    "http://$host$path")" || return 1
  case "$response" in
    30[12378]" https://$host$path"|30[12378]" https://$host:443$path") ;;
    *)
      echo "HTTP port 80 returned ${response%% *}; expected a redirect to https://$host$path" >&2
      return 1
      ;;
  esac

  response="$("${probe[@]}" --resolve "$host:443:127.0.0.1" --write-out '%{http_code} %{redirect_url}' \
    "https://$host$path")" || return 1
  status="${response%% *}"
  if [[ "$path" == "/" ]]; then
    service=hubuum-web
    case "$response" in
      2[0-9][0-9]" "*|30[12378]" "?*) return 0 ;;
    esac
  else
    service=hubuum-api
    if [[ "$status" == 200 ]]; then
      return 0
    fi
  fi
  # An interrupted upgrade may leave Caddy up with both replicas stopped.
  # A gateway error still proves both published ports work before recovery.
  if [[ "$phase" == before && ( "$status" == 502 || "$status" == 503 ) ]] &&
     ! hubuum_service_is_healthy "$service" && ! hubuum_service_is_healthy "$service-standby"; then
    echo "Caddy is reachable; continuing recovery of $service (HTTP $status)."
    return 0
  fi
  echo "HTTPS port 443 returned unexpected HTTP $status for $host$path" >&2
  return 1
}

hubuum_check_published_ports() {
  local phase="$1" host path deadline container_id message
  if [[ "$INSTALL_MODE" == all ]]; then
    host="$(read_env_value WEB_FQDN || true)"
    path=/
  else
    host="$(read_env_value API_FQDN || true)"
    path=/healthz
  fi
  if [[ -z "$host" ]]; then
    echo "ERROR: missing public hostname for $INSTALL_MODE mode in $ENV_FILE" >&2
    return 1
  fi
  if ! command -v curl >/dev/null; then
    echo "ERROR: published-port checks require curl on the host" >&2
    return 1
  fi
  echo "Checking published ports 80 and 443 for $host $phase rollout..."
  deadline=$((SECONDS + ${HUBUUM_ROLLOUT_CADDY_TIMEOUT_SECONDS:-180}))
  while ! message="$(hubuum_probe_published_site "$host" "$path" "$phase" 2>&1)"; do
    if (( SECONDS >= deadline )); then
      echo "ERROR: Caddy published-port check failed $phase rollout for $host via 127.0.0.1." >&2
      printf '%s\n' "$message" >&2
      container_id="$(hubuum_service_container_id caddy)"
      if [[ -n "$container_id" ]]; then
        "$ENGINE_PATH" inspect --format 'Caddy IP: {{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$container_id" >&2 || true
        "$ENGINE_PATH" port "$container_id" >&2 || true
      fi
      return 1
    fi
    sleep 2
  done
  [[ -z "$message" ]] || printf '%s\n' "$message"
}

hubuum_caddy_has_container_dependencies() {
  local container_id
  local dependencies

  container_id="$(hubuum_service_container_id caddy)"
  [[ -n "$container_id" ]] || return 1
  dependencies="$(
    "$ENGINE_PATH" inspect \
      --format '{{range .Dependencies}}{{println .}}{{end}}' \
      "$container_id" 2>/dev/null || true
  )"
  [[ -n "$dependencies" ]]
}

hubuum_remove_legacy_caddy_dependencies() {
  hubuum_caddy_has_container_dependencies || return 0

  echo "Recreating Caddy once to remove legacy Podman container dependencies..."
  "${COMPOSE_CMD[@]}" up -d --no-deps --force-recreate caddy
  hubuum_wait_for_rollout_health caddy
}

hubuum_reload_caddy() {
  local output

  echo "Reloading Caddy if its configuration changed..."
  if ! output="$(
    "${COMPOSE_CMD[@]}" exec -T caddy \
      caddy reload --config /etc/caddy/Caddyfile --adapter caddyfile 2>&1
  )"; then
    echo "ERROR: Caddy reload failed" >&2
    printf '%s\n' "$output" >&2
    return 1
  fi
}

hubuum_caddy_upstreams() {
  "${COMPOSE_CMD[@]}" exec -T caddy \
    wget -qO- \
    http://127.0.0.1:2019/reverse_proxy/upstreams
}

hubuum_caddy_upstream_status_is_eligible() {
  local upstreams="$1"
  shift
  local address
  local found
  local normalized
  local upstream

  [[ "$#" -gt 0 ]] || return 1
  normalized="${upstreams//[[:space:]]/}"

  # Caddy returns a flat JSON array with one object per configured upstream.
  # An address can occur in more than one route, so require every matching
  # entry to be eligible. This prevents an eligible metrics entry from hiding
  # an ineligible public API entry for the same container.
  for address in "$@"; do
    found="false"
    while IFS= read -r -d '}' upstream || [[ -n "$upstream" ]]; do
      if [[ "$upstream" == *"\"address\":\"${address}\""* ]]; then
        found="true"
        [[ "$upstream" =~ \"fails\":0(,|$) ]] || return 1
      fi
    done <<<"$normalized"
    [[ "$found" == "true" ]] || return 1
  done
}

hubuum_caddy_upstreams_are_eligible() {
  local upstreams

  if ! upstreams="$(hubuum_caddy_upstreams 2>/dev/null)"; then
    return 1
  fi

  hubuum_caddy_upstream_status_is_eligible "$upstreams" "$@"
}

hubuum_wait_for_caddy_upstreams() {
  local timeout_seconds="${HUBUUM_ROLLOUT_CADDY_TIMEOUT_SECONDS:-180}"
  local deadline

  [[ "$#" -gt 0 ]] || {
    echo "ERROR: at least one required Caddy upstream address is required" >&2
    return 1
  }
  hubuum_require_positive_seconds "Caddy upstream timeout" "$timeout_seconds" || return 1
  deadline=$((SECONDS + timeout_seconds))

  echo "Waiting for required Caddy upstreams to clear failure marks..."
  while (( SECONDS < deadline )); do
    if hubuum_caddy_upstreams_are_eligible "$@"; then
      return 0
    fi
    sleep 2
  done

  echo "ERROR: Caddy did not report required upstreams eligible within ${timeout_seconds}s" >&2
  printf 'Required Caddy upstream: %s\n' "$@" >&2
  hubuum_caddy_upstreams >&2 || true
  return 1
}

hubuum_reload_caddy_and_wait_for_upstreams() {
  hubuum_reload_caddy || return 1
  hubuum_wait_for_caddy_upstreams "$@"
}

hubuum_run_migrations() {
  if [[ "${DATABASE_MANAGED:-true}" == "true" && "${DATABASE_ROLE_MODE:-${HUBUUM_DATABASE_ROLE_MODE:-single}}" == "split" ]]; then
    echo "Reconciling managed database roles..."
    "${COMPOSE_CMD[@]}" --profile administration run --rm --no-deps -T hubuum-migrate \
      --database-role-setup-sql | \
      "${COMPOSE_CMD[@]}" exec -T postgres \
        psql --set ON_ERROR_STOP=1 --username hubuum --dbname hubuum || return 1
    "${COMPOSE_CMD[@]}" run --rm --no-deps -T \
      --entrypoint /usr/local/bin/hubuum-set-database-role-passwords postgres || return 1
  fi
  echo "Running one-shot database migrations..."
  "${COMPOSE_CMD[@]}" --profile administration run --rm --no-deps -T hubuum-migrate --migrate
}

hubuum_drain_primary_workers_for_migrations() {
  local standby_health

  if ! hubuum_service_is_healthy hubuum-api; then
    return 1
  fi

  standby_health="$(hubuum_service_health hubuum-api-standby)"
  if [[ "$standby_health" == "missing" ]]; then
    # First adoption of rolling services has no old API-only replica to carry
    # traffic. Its documented upgrade contract requires an idle task queue.
    return 1
  fi
  if [[ "$standby_health" != "healthy" && "$standby_health" != "running" ]]; then
    echo "ERROR: API standby is not healthy; refusing to migrate while old-version workers remain online" >&2
    return 2
  fi

  # Container health can recover before Caddy clears an earlier active or
  # passive failure mark. Do not drain the primary until the proxy confirms
  # that the standby can actually carry public traffic.
  if ! hubuum_wait_for_caddy_upstreams "hubuum-api-standby:${API_PORT}"; then
    echo "ERROR: Caddy does not have an eligible API standby; refusing to drain the primary" >&2
    return 2
  fi

  echo "Stopping the all-role primary to drain old-version workers..."
  "${COMPOSE_CMD[@]}" stop hubuum-api
}

hubuum_restart_primary_after_failed_migration() {
  echo "Migration failed; restarting the drained primary..."
  "${COMPOSE_CMD[@]}" start hubuum-api
  hubuum_wait_for_rollout_health hubuum-api
}

hubuum_offline_upgrade() {
  local -a upstreams=("hubuum-api:${API_PORT}" "hubuum-api-standby:${API_PORT}")
  hubuum_remove_legacy_caddy_dependencies || return 1
  echo "Starting an offline upgrade or recovery; stopping both APIs, workers, and the restore executor..."
  "${COMPOSE_CMD[@]}" stop --timeout 75 \
    hubuum-api hubuum-api-standby hubuum-restore-executor || return 1
  # Do not restart old binaries if migration or startup fails. Some migrations
  # may already have committed; recovery requires the pre-upgrade snapshot.
  if ! hubuum_start_stack; then
    echo "ERROR: offline upgrade failed; keep old binaries stopped. Fix forward or restore the pre-upgrade database snapshot before recovery." >&2
    return 1
  fi
  if [[ "$INSTALL_MODE" == "all" ]]; then
    upstreams+=("hubuum-web:3000" "hubuum-web-standby:3000")
  fi
  hubuum_reload_caddy_and_wait_for_upstreams "${upstreams[@]}"
}

hubuum_start_stack() {
  echo "Starting the initial Hubuum stack..."

  hubuum_ensure_infrastructure || return 1
  hubuum_run_migrations || return 1

  "${COMPOSE_CMD[@]}" up -d --no-deps --force-recreate hubuum-restore-executor || return 1

  "${COMPOSE_CMD[@]}" up -d --no-deps hubuum-api || return 1
  hubuum_wait_for_rollout_health hubuum-api || return 1

  "${COMPOSE_CMD[@]}" up -d --no-deps hubuum-api-standby || return 1
  hubuum_wait_for_rollout_health hubuum-api-standby || return 1

  if [[ "$INSTALL_MODE" == "all" ]]; then
    "${COMPOSE_CMD[@]}" up -d --no-deps hubuum-web hubuum-web-standby || return 1
    hubuum_wait_for_rollout_health hubuum-web || return 1
    hubuum_wait_for_rollout_health hubuum-web-standby || return 1
  fi

  hubuum_roll_monitoring || return 1
  "${COMPOSE_CMD[@]}" up -d --no-deps caddy
}

hubuum_roll_monitoring() {
  if [[ "${MONITORING_ENABLED:-false}" == "true" ]]; then
    # Recreate to load refreshed rules/provisioning and resolve current backend
    # container addresses. Named volumes retain time series and Grafana accounts.
    "${COMPOSE_CMD[@]}" up -d --no-deps --force-recreate prometheus grafana || return 1
    hubuum_wait_for_rollout_health prometheus || return 1
    hubuum_wait_for_rollout_health grafana || return 1
  else
    local container_ids container_id service
    local -a monitoring_containers=()

    container_ids="$(hubuum_all_container_ids)" || return 1
    while IFS= read -r container_id; do
      [[ -n "$container_id" ]] || continue
      service="$("$ENGINE_PATH" inspect \
        --format '{{ index .Config.Labels "com.docker.compose.service" }}' \
        "$container_id")" || return 1
      case "$service" in
        prometheus|grafana) monitoring_containers+=("$container_id") ;;
      esac
    done <<< "$container_ids"
    if [[ "${#monitoring_containers[@]}" -gt 0 ]]; then
      echo "Removing disabled monitoring containers; retaining their data volumes..."
      "$ENGINE_PATH" stop "${monitoring_containers[@]}" || return 1
      "$ENGINE_PATH" rm "${monitoring_containers[@]}" || return 1
    fi
  fi
}

hubuum_roll_services() {
  local migration_mode
  local application_containers
  local api_primary_recovered="false"
  local drain_status
  local primary_workers_drained="false"
  local web_primary_recovered="false"
  local web_primary_health
  local web_standby_health
  local -a primary_upstreams=()
  local -a recovered_upstreams=()
  local -a standby_upstreams=("hubuum-api-standby:${API_PORT}")

  application_containers="$(hubuum_application_container_ids)" || return 1
  # The updater requires preflight even after compose down removed containers
  # but retained the database. Fresh installs may still need to create roles.
  if [[ -n "$application_containers" || "${HUBUUM_ROLLOUT_REQUIRE_PREFLIGHT:-false}" == "true" ]]; then
    # Ordinary uninstall preserves the database volume but removes its container.
    # The preflight uses --no-deps, so only bring up the managed database here.
    if [[ "${DATABASE_MANAGED:-true}" == "true" ]]; then
      hubuum_ensure_infrastructure_service postgres || return 1
    fi
    # Podman Compose can filter profiled services before resolving an explicit
    # run target. Activate the migrator's profile for this one-shot command.
    if ! migration_mode="$("${COMPOSE_CMD[@]}" --profile administration run --rm --no-deps -T hubuum-migrate --migration-mode)"; then
      echo "ERROR: migration preflight failed; no application processes were stopped. Use a candidate with --migration-mode support and review its upgrade requirements." >&2
      return 1
    fi
    case "$migration_mode" in
      offline) hubuum_offline_upgrade; return $? ;;
      rolling)
        if ! hubuum_service_is_healthy hubuum-api && ! hubuum_service_is_healthy hubuum-api-standby; then
          hubuum_offline_upgrade
          return $?
        fi
        ;;
      *) echo "ERROR: invalid migration mode: $migration_mode" >&2; return 1 ;;
    esac
  fi

  if ! hubuum_caddy_is_running; then
    hubuum_start_stack || return 1
    return 0
  fi

  hubuum_remove_legacy_caddy_dependencies
  hubuum_roll_monitoring
  hubuum_ensure_infrastructure
  if hubuum_drain_primary_workers_for_migrations; then
    primary_workers_drained="true"
  else
    drain_status=$?
    if [[ "$drain_status" -eq 2 ]]; then
      return 1
    fi
  fi
  if ! hubuum_run_migrations; then
    if [[ "$primary_workers_drained" == "true" ]]; then
      hubuum_restart_primary_after_failed_migration || true
    fi
    return 1
  fi
  "${COMPOSE_CMD[@]}" up -d --no-deps --force-recreate hubuum-restore-executor
  if [[ "$primary_workers_drained" == "true" ]]; then
    hubuum_roll_service hubuum-api
    api_primary_recovered="true"
    recovered_upstreams+=("hubuum-api:${API_PORT}")
  fi

  # A previous rollout may have left the primary unhealthy. Recover it while
  # the healthy standby still owns traffic; recreating the standby first would
  # otherwise remove the only usable upstream.
  if ! hubuum_service_is_healthy hubuum-api; then
    if ! hubuum_service_is_healthy hubuum-api-standby; then
      echo "ERROR: neither backend replica is healthy; refusing to replace either one" >&2
      return 1
    fi
    hubuum_roll_service hubuum-api
    api_primary_recovered="true"
    recovered_upstreams+=("hubuum-api:${API_PORT}")
  fi

  if [[ "$INSTALL_MODE" == "all" ]] && ! hubuum_service_is_healthy hubuum-web; then
    web_primary_health="$(hubuum_service_health hubuum-web)"
    web_standby_health="$(hubuum_service_health hubuum-web-standby)"
    if hubuum_service_is_healthy hubuum-web-standby; then
      hubuum_roll_service hubuum-web
      web_primary_recovered="true"
      recovered_upstreams+=("hubuum-web:3000")
    elif [[ "$web_primary_health" != "missing" || "$web_standby_health" != "missing" ]]; then
      echo "ERROR: neither frontend replica is healthy; refusing to replace either one" >&2
      return 1
    fi
  fi

  if [[ "${#recovered_upstreams[@]}" -gt 0 ]]; then
    hubuum_reload_caddy_and_wait_for_upstreams "${recovered_upstreams[@]}"
  fi

  # Upgrade every standby while its primary remains available. Reload only
  # after all standbys are proven healthy, then wait for Caddy's passive failure
  # window to clear before replacing a primary. A changed Caddyfile, such as a
  # legacy upgrade, is still applied without forcing unchanged configs to be
  # reprovisioned.
  hubuum_roll_service hubuum-api-standby
  if [[ "$INSTALL_MODE" == "all" ]]; then
    hubuum_roll_service hubuum-web-standby
    standby_upstreams+=("hubuum-web-standby:3000")
  fi
  hubuum_reload_caddy_and_wait_for_upstreams "${standby_upstreams[@]}"

  if [[ "$api_primary_recovered" != "true" ]]; then
    hubuum_roll_service hubuum-api
    primary_upstreams+=("hubuum-api:${API_PORT}")
  fi
  if [[ "$INSTALL_MODE" == "all" && "$web_primary_recovered" != "true" ]]; then
    hubuum_roll_service hubuum-web
    primary_upstreams+=("hubuum-web:3000")
  fi
  if [[ "${#primary_upstreams[@]}" -gt 0 ]]; then
    hubuum_reload_caddy_and_wait_for_upstreams "${primary_upstreams[@]}"
  fi
}

hubuum_rollout() {
  local updating="${HUBUUM_ROLLOUT_REQUIRE_PREFLIGHT:-false}" status
  hubuum_validate_rollout_timeouts || return 1
  if [[ "$updating" == true ]] && hubuum_caddy_is_running; then
    hubuum_check_published_ports before || return 1
  fi
  # Keep errexit active inside the rolling sequence.
  hubuum_roll_services
  status=$?
  [[ "$status" == 0 ]] || return "$status"
  if [[ "$updating" == true ]]; then
    hubuum_check_published_ports after
  fi
}
