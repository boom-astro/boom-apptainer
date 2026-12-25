#!/usr/bin/env bash

# Script to start Boom services using Apptainer containers. Arguments:
# $1 = boom directory
# $2 = service to start:
#      - all         : starts all services
#      - api         : starts the Boom API service
#      - task-worker : starts the task worker (queued catalog ingests, migrations, reprocessing)
#      - linker      : starts the ZTF moving-object linker (runs once each night is over)
#      - gcn-consumer : starts the GCN notice consumer (skipped without BOOM_GCN__CLIENT_ID and BOOM_GCN__CLIENT_SECRET)
#      - boom        : starts boom instance and scheduler/consumer if survey name/date provided
#      - consumer    : starts the consumer process
#      - scheduler   : starts the scheduler process
#      - dev         : starts the BOOM dev instance (source bind-mounted; opt-in, not part of "all")
#      - mongo       : starts the MongoDB instance
#      - kafka       : starts the kafka instance
#      - valkey      : starts the Valkey instance
#      - prometheus  : starts the Prometheus instance
#      - grafana     : starts the Grafana instance (opt-in, not part of "all")
#      - otel        : starts OpenTelemetry Collector process
#      - tempo       : starts the Grafana Tempo instance (opt-in, not part of "all")
#      - listener    : starts Boom healthcheck listener process
#      - kuma        : starts the Kuma instance
#      - tempo-inference : starts the TEMPO classification service the API calls
#
# Additional arguments for 'boom', 'consumer', or 'scheduler':
# $3 = survey name (required for consumer/scheduler)
# $4 = date option (optional, used by consumer; --from=YYYYMMDD to catch up from
#      that night onwards, --on=YYYYMMDD to replay it alone, a bare YYYYMMDD
#      means --from, omit to follow the current UTC day)
# $5 = program ID (optional, used by consumer)
# $6 = scheduler config path (optional, used by scheduler)
#
# Services start in dependency order, so the first one not healthy within
# STARTUP_TIMEOUT seconds (default 300) aborts the whole start.
# Background processes run under setsid so a Ctrl-C here does not stop them.

BOOM_DIR="$1"
LOGS_DIR="$BOOM_DIR/logs/boom"
PERSISTENT_DIR="$BOOM_DIR/apptainer/persistent"
SCRIPTS_DIR="$BOOM_DIR/apptainer/scripts"
HEALTHCHECK_DIR="$SCRIPTS_DIR/healthcheck"
SIF_DIR="$BOOM_DIR/apptainer/sif"
STARTUP_TIMEOUT=${STARTUP_TIMEOUT:-300}

# -----------------------------
# Load environment variables from .env file
# -----------------------------
# Sourced before CONFIG_FILE so BOOM_CONFIG_PATH is visible.
set -a
source "$BOOM_DIR/.env"
set +a

# Relative BOOM_CONFIG_PATH resolves against $BOOM_DIR.
CONFIG_FILE="${BOOM_CONFIG_PATH:-config.yaml}"
if [[ "$CONFIG_FILE" != /* ]]; then
  CONFIG_FILE="$BOOM_DIR/$CONFIG_FILE"
fi

YELLOW="\e[33m"
GREEN="\e[32m"
BLUE="\e[34m"
RED="\e[31m"
END="\e[0m"

mkdir -p "$LOGS_DIR"
mkdir -p "$PERSISTENT_DIR"

current_datetime() {
    TZ=utc date "+%Y-%m-%d %H:%M:%S"
}

start_service() {
    local service="$1"
    local target="$2"
    if [[ "$target" = "all" || "$target" = "$service" ]]; then
        return 0
    fi
    return 1
}

fresh_log() {
    local log="$1"
    if [ -s "$log" ]; then
        mv "$log" "${log%.log}.$(TZ=utc date +%Y%m%dT%H%M%SZ).log"
    fi
    echo "$log"
}

wait_healthy() {
    local name="$1"
    shift
    if ! timeout --foreground "$STARTUP_TIMEOUT" "$@"; then
        echo -e "${RED}$(current_datetime) - $name not healthy within ${STARTUP_TIMEOUT}s, aborting${END}"
        exit 1
    fi
}

if [ "$2" != "all" ] && [ "$2" != "boom" ] && [ "$2" != "consumer" ] && [ "$2" != "scheduler" ] && [ "$2" != "api" ] \
  && [ "$2" != "task-worker" ] && [ "$2" != "linker" ] && [ "$2" != "gcn-consumer" ] && [ "$2" != "dev" ] && [ "$2" != "mongo" ] && [ "$2" != "kafka" ] && [ "$2" != "valkey" ] && [ "$2" != "prometheus" ] \
  && [ "$2" != "grafana" ] && [ "$2" != "otel" ] && [ "$2" != "tempo" ] && [ "$2" != "listener" ] && [ "$2" != "kuma" ] && [ "$2" != "tempo-inference" ]; then
  echo -e "${RED}Error: Invalid service name '$2'.${END}"
  echo -e "  ${BLUE}<service>:${END} ${GREEN}boom | consumer | scheduler | api | task-worker | linker | gcn-consumer | dev | mongo | kafka | valkey | prometheus | grafana | otel | tempo | listener | kuma | tempo-inference | all${END}"
  exit 1
fi

# -----------------------------
# BOOM dev
# -----------------------------
if [ "$2" = "dev" ]; then
  mkdir -p "$PERSISTENT_DIR/target" "$PERSISTENT_DIR/boompy-venv"
  if apptainer instance list | awk '{print $1}' | grep -xq "dev"; then
    echo -e "${YELLOW}$(current_datetime) - dev instance is already running${END}"
    exit 0
  fi
  echo "$(current_datetime) - Starting dev instance"
  apptainer instance start \
    --bind "$BOOM_DIR/.env:/app/.env" \
    --bind "$CONFIG_FILE:/app/config.yaml" \
    --bind "$BOOM_DIR/src:/app/src" \
    --bind "$BOOM_DIR/Cargo.toml:/app/Cargo.toml" \
    --bind "$BOOM_DIR/Cargo.lock:/app/Cargo.lock" \
    --bind "$BOOM_DIR/build.rs:/app/build.rs" \
    --bind "$BOOM_DIR/proto:/app/proto" \
    --bind "$BOOM_DIR/apache-avro-macros:/app/apache-avro-macros" \
    --bind "$BOOM_DIR/boompy:/app/boompy" \
    --bind "$PERSISTENT_DIR/boompy-venv:/opt/boompy-venv" \
    --bind "$BOOM_DIR/data:/app/data" \
    --bind "$PERSISTENT_DIR/target:/app/target" \
    "$SIF_DIR/dev.sif" dev
  echo -e "${GREEN}Boom dev instance started${END}"
  exit 0
fi

# -----------------------------
# MongoDB
# -----------------------------
if start_service "mongo" "$2"; then
  if "$HEALTHCHECK_DIR/mongodb-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - MongoDB is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting MongoDB"
    mkdir -p "$PERSISTENT_DIR/mongodb"
    mkdir -p "$LOGS_DIR/mongodb"
    apptainer instance run --env-file .env \
      --bind "$PERSISTENT_DIR/mongodb:/data/db" \
      --bind "$LOGS_DIR/mongodb:/log" \
      "$SIF_DIR/mongo.sif" mongo
    sleep 5
    wait_healthy MongoDB "$HEALTHCHECK_DIR/mongodb-healthcheck.sh"
  fi
fi

# -----------------------------
# Valkey
# -----------------------------
if start_service "valkey" "$2"; then
  if "$HEALTHCHECK_DIR/valkey-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Valkey is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Valkey"
    mkdir -p "$PERSISTENT_DIR/valkey"
    mkdir -p "$LOGS_DIR/valkey"
    apptainer instance run --env-file .env \
      --bind "$PERSISTENT_DIR/valkey:/data" \
      --bind "$LOGS_DIR/valkey:/log" \
      "$SIF_DIR/valkey.sif" valkey
    wait_healthy Valkey "$HEALTHCHECK_DIR/valkey-healthcheck.sh"
  fi
fi

# -----------------------------
# Kafka
# -----------------------------
if start_service "kafka" "$2"; then
  if "$HEALTHCHECK_DIR/kafka-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Kafka is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Kafka"
    mkdir -p "$PERSISTENT_DIR/kafka_data"
    mkdir -p "$LOGS_DIR/kafka"
    apptainer instance run --env-file .env \
      --bind "$BOOM_DIR/config/kafka_server_jaas.conf:/etc/kafka/kafka_server_jaas.conf:ro" \
      --bind "$PERSISTENT_DIR/kafka_data:/var/lib/kafka/data" \
      --bind "$PERSISTENT_DIR/kafka_data:/opt/kafka/config" \
      --bind "$LOGS_DIR/kafka:/opt/kafka/logs" \
      "$SIF_DIR/kafka.sif" kafka
    wait_healthy Kafka "$HEALTHCHECK_DIR/kafka-healthcheck.sh"

    if [ "$3" = "init" ]; then
      echo "$(current_datetime) - Initializing Kafka ACLs"
      apptainer exec --bind "$BOOM_DIR/scripts/init_kafka_acls.sh:/init_kafka_acls.sh" \
        "$SIF_DIR/kafka.sif" /bin/bash /init_kafka_acls.sh apptainer
    fi
  fi
fi

# -----------------------------
# Prometheus
# -----------------------------
if start_service "prometheus" "$2"; then
  if "$HEALTHCHECK_DIR/prometheus-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Prometheus is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Prometheus instance"
    mkdir -p "$LOGS_DIR/prometheus"
    mkdir -p "$PERSISTENT_DIR/prometheus"
    apptainer instance start \
      --env-file .env \
      --bind "$BOOM_DIR/config/prometheus.yaml:/etc/prometheus/prometheus.yaml" \
      --bind "$PERSISTENT_DIR/prometheus:/prometheus/data" \
      --bind "$LOGS_DIR/prometheus:/var/log" \
      "$SIF_DIR/prometheus.sif" prometheus
    wait_healthy Prometheus "$HEALTHCHECK_DIR/prometheus-healthcheck.sh"
  fi
fi

# -----------------------------
# Grafana (opt-in)
# -----------------------------
if [ "$2" = "grafana" ]; then
  if "$HEALTHCHECK_DIR/grafana-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Grafana is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Grafana"
    mkdir -p "$PERSISTENT_DIR/grafana"
    mkdir -p "$LOGS_DIR/grafana"
    # Dashboards are bound on top of the data directory, so bind order matters.
    apptainer instance start \
      --env-file .env \
      --bind "$PERSISTENT_DIR/grafana:/var/lib/grafana" \
      --bind "$BOOM_DIR/config/grafana/provisioning:/etc/grafana/provisioning:ro" \
      --bind "$BOOM_DIR/config/apptainer-grafana-datasources.yaml:/etc/grafana/provisioning/datasources/prometheus.yaml:ro" \
      --bind "$BOOM_DIR/config/grafana/dashboards:/var/lib/grafana/dashboards:ro" \
      --bind "$BOOM_DIR/scripts/grafana-dashboard-provisioning.sh:/scripts/grafana-dashboard-provisioning.sh:ro" \
      --bind "$LOGS_DIR/grafana:/var/log/grafana" \
      "$SIF_DIR/grafana.sif" grafana
    wait_healthy Grafana "$HEALTHCHECK_DIR/grafana-healthcheck.sh"
  fi
fi

# -----------------------------
# Grafana Tempo (opt-in, re-enable the traces pipeline in apptainer-otel-collector-config.yaml first)
# -----------------------------
if [ "$2" = "tempo" ]; then
  if "$HEALTHCHECK_DIR/process-healthcheck.sh" "/tempo -config.file" tempo > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Tempo is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Tempo"
    mkdir -p "$PERSISTENT_DIR/tempo"
    mkdir -p "$LOGS_DIR/tempo"
    # Tempo inherits the host OTEL_EXPORTER_OTLP_ENDPOINT, so disable its self-export.
    setsid apptainer exec \
      --env OTEL_TRACES_EXPORTER=none \
      --bind "$BOOM_DIR/config/apptainer-tempo-config.yaml:/etc/tempo/config.yaml" \
      --bind "$PERSISTENT_DIR/tempo:/var/tempo" \
      --bind "$LOGS_DIR/tempo:/var/log/tempo" \
      "$SIF_DIR/tempo.sif" /tempo -config.file=/etc/tempo/config.yaml \
      > "$(fresh_log "$LOGS_DIR/tempo/tempo.log")" 2>&1 &
    sleep 1
    wait_healthy Tempo "$HEALTHCHECK_DIR/process-healthcheck.sh" "/tempo -config.file" tempo
  fi
fi

# -----------------------------
# OpenTelemetry Collector
# -----------------------------
if start_service "otel" "$2"; then
  if "$HEALTHCHECK_DIR/process-healthcheck.sh" "otelcol" otel-collector > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Otel Collector is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Otel Collector"
    mkdir -p "$LOGS_DIR/otel"
    setsid apptainer exec \
      --bind "$BOOM_DIR/config/apptainer-otel-collector-config.yaml:/etc/otelcol/config.yaml" \
      --bind "$LOGS_DIR/otel:/var/log/otel" \
      "$SIF_DIR/otel.sif" /otelcol --config /etc/otelcol/config.yaml \
      > "$(fresh_log "$LOGS_DIR/otel/otel.log")" 2>&1 &
    sleep 1
    wait_healthy "Otel Collector" "$HEALTHCHECK_DIR/process-healthcheck.sh" "otelcol" otel-collector
  fi
fi

# -----------------------------
# Healthcheck listener
# -----------------------------
if start_service "listener" "$2"; then
  if "$HEALTHCHECK_DIR/boom-listener-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Boom healthcheck listener is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Boom healthcheck listener"
    mkdir -p "$LOGS_DIR/listener"
    setsid python3 "$HEALTHCHECK_DIR/boom-healthcheck-listener.py" > "$(fresh_log "$LOGS_DIR/listener/listener.log")" 2>&1 &
    wait_healthy "Boom healthcheck listener" "$HEALTHCHECK_DIR/boom-listener-healthcheck.sh"
  fi
fi

# -----------------------------
# Boom
# -----------------------------
if start_service "boom" "$2" || start_service "consumer" "$2" || start_service "scheduler" "$2"; then
  survey=$3
  # Exported, not --env: instance start does not forward it to apptainer exec.
  export BOOM_GPU__ENABLED="${BOOM_GPU__ENABLED:-false}"
  # Only ZTF uses the GPU; LSST/DECam/WINTER always run on CPU.
  BOOM_SIF="boom.sif"
  NV_FLAG=""
  if [ "${BOOM_GPU__ENABLED:-false}" = "true" ] && [ "$survey" = "ztf" ]; then
    echo -e "${YELLOW}$(current_datetime) - BOOM_GPU__ENABLED is true and survey is ztf; using BOOM GPU image with --nv flag for GPU support${END}"
    BOOM_SIF="boom-gpu.sif"
    NV_FLAG="--nv"
  fi

  if [ "$2" = "boom" ] && [ -z "$survey" ]; then
    if apptainer instance list | awk '{print $1}' | grep -xq "boom"; then
      echo && echo -e "${YELLOW}$(current_datetime) - Boom is already running${END}"
    else
      echo && echo "$(current_datetime) - Starting boom instance"
      apptainer instance start $NV_FLAG \
        --bind "$BOOM_DIR/.env:/app/.env" \
        --bind "$CONFIG_FILE:/app/config.yaml" \
        "$SIF_DIR/$BOOM_SIF" boom
    fi
    echo -e "${YELLOW}$(current_datetime) - Survey name not provided, consumer or scheduler cannot be started.${END}"

  elif [ -z "$survey" ]; then
    echo && echo -e "${RED}$(current_datetime) - Survey name not provided, consumer or scheduler cannot be started.${END}"
    echo -e "${BLUE}apptainer_start.sh start <service|all|'empty'> [survey_name] [date_option] [program_id] [scheduler_config_path]${END} ${YELLOW}('empty' will default to all}${END}"
    echo -e "  ${BLUE}<service>:${END} ${GREEN}boom | consumer | scheduler | mongo | kafka | valkey | prometheus | grafana | otel | tempo | listener | kuma | all${END}"
    echo -e "  ${YELLOW}The following arguments are only required if starting <all|boom|consumer|scheduler>${END}:"
    echo -e "  ${BLUE}[survey_name]:${END} ${GREEN}lsst | ztf | decam | winter | askap | roman${END}"
    echo -e "  ${BLUE}[date_option]:${END} ${GREEN}--from=YYYYMMDD | --on=YYYYMMDD | YYYYMMDD${END} ${YELLOW}(optional, omit to follow the current day, --from to catch up from a past one, --on to replay it alone)${END}"
    echo -e "  ${BLUE}[program_id]:${END} ${GREEN}public | partnership | caltech${END} ${YELLOW}(only for ztf)${END}"

  else
    if apptainer instance list | awk '{print $1}' | grep -xq "boom${survey:+_$survey}"; then
      echo && echo -e "${YELLOW}$(current_datetime) - Boom is already running${END}"
    else
      echo && echo "$(current_datetime) - Starting boom${survey:+_$survey} instance"
      apptainer instance start $NV_FLAG \
        --bind "$BOOM_DIR/.env:/app/.env" \
        --bind "$CONFIG_FILE:/app/config.yaml" \
        "$SIF_DIR/$BOOM_SIF" "boom${survey:+_$survey}"
      sleep 3
    fi

    # -----------------------------
    # Boom Consumer
    # -----------------------------
    if start_service "boom" "$2" || start_service "consumer" "$2"; then
      date_option="$4"
      progs="$5"

      # Without a date the consumer follows the current UTC day and rolls over on its own.
      if [[ "$date_option" =~ ^[0-9]{8}$ ]]; then
        date_option="--from=$date_option"
      elif [ -n "$date_option" ] && ! [[ "$date_option" =~ ^--(from|on)=[0-9]{8}$ ]]; then
        echo -e "${RED}Error: Invalid date option '$date_option', expected --from=YYYYMMDD, --on=YYYYMMDD or YYYYMMDD.${END}"
        exit 1
      fi
      date="${date_option#*=}"

      if [[ -n "$progs" && "$progs" == "all" ]]; then
        progs="public,partnership,caltech"
      elif [[ -n "$progs" && ! "$progs" =~ ^(public|partnership|caltech)(,(public|partnership|caltech))*$ ]]; then
        echo -e "${RED}Error: Invalid program IDs '$5'.${END}"
        echo -e "  ${BLUE}[program_ids]:${END} ${GREEN}public | partnership | caltech${END} (comma-separated)"
        exit 1
      fi

      ARGS=("$survey")
      [ -n "$date_option" ] && ARGS+=("$date_option")
      [ -n "$progs" ] && ARGS+=("--programids" "$progs")
      if pgrep -f "/app/kafka_consumer ${ARGS[*]}" > /dev/null; then
        echo -e "${YELLOW}Boom consumer already running for survey $survey${date_option:+ ($date_option)}${progs:+ for program $progs}.${END}"
      else
        setsid apptainer exec --pwd /app \
          "instance://boom_$survey" /app/kafka_consumer "${ARGS[@]}" \
          > "$(fresh_log "$LOGS_DIR/${survey}${date:+_$date}${progs:+_${progs//,/_}}_consumer.log")" 2>&1 &
        echo -e "${GREEN}Boom consumer started for survey $survey${date_option:+ ($date_option)}${progs:+ for program $progs}${END}"
      fi
    fi

    # -----------------------------
    # Boom Scheduler
    # -----------------------------
    if start_service "boom" "$2" || start_service "scheduler" "$2"; then
      ARGS=("$survey")
      [ -n "$6" ] && ARGS+=("$6") # $6=config path
      if pgrep -f "/app/scheduler ${ARGS[*]}" > /dev/null; then
        echo -e "${YELLOW}Boom scheduler already running.${END}"
      else
        setsid apptainer exec --pwd /app "instance://boom_$survey" /app/scheduler \
          "${ARGS[@]}" > "$(fresh_log "$LOGS_DIR/${survey}_scheduler.log")" 2>&1 &
        echo -e "${GREEN}Boom scheduler started for survey $survey${END}"
      fi
    fi
  fi
fi

# -----------------------------
# Api
# -----------------------------
if start_service "api" "$2"; then
  if apptainer instance list | awk '{print $1}' | grep -xq "api"; then
    echo && echo -e "${YELLOW}$(current_datetime) - API instance is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting API instance"
    apptainer instance start \
      --bind "$BOOM_DIR/.env:/app/.env" \
      --bind "$CONFIG_FILE:/app/config.yaml" \
      "$SIF_DIR/api.sif" api
    sleep 3
  fi

  if pgrep -f "/app/boom-api" > /dev/null; then
    echo -e "${YELLOW}Boom API already running.${END}"
  else
    setsid apptainer exec --pwd /app "instance://api" /app/boom-api \
      > "$(fresh_log "$LOGS_DIR/api.log")" 2>&1 &
    wait_healthy API "$HEALTHCHECK_DIR/api-healthcheck.sh"
  fi
fi

# -----------------------------
# Task worker
# -----------------------------
if start_service "task-worker" "$2"; then
  if apptainer instance list | awk '{print $1}' | grep -xq "task_worker"; then
    echo && echo -e "${YELLOW}$(current_datetime) - Task worker instance is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting task worker instance"
    mkdir -p "$PERSISTENT_DIR/catalog_data"
    # enrich_reprocess loads the ONNX models in-process, so on a GPU stack it runs where the GPU is.
    TASK_SIF="boom.sif"
    TASK_NV=""
    if [ "${BOOM_GPU__ENABLED:-false}" = "true" ]; then
      TASK_SIF="boom-gpu.sif"
      TASK_NV="--nv"
    fi
    apptainer instance start $TASK_NV \
      --bind "$BOOM_DIR/.env:/app/.env" \
      --bind "$CONFIG_FILE:/app/config.yaml" \
      --bind "$PERSISTENT_DIR/catalog_data:/app/data/catalogs" \
      "$SIF_DIR/$TASK_SIF" task_worker
    sleep 3
  fi

  if pgrep -f "/app/task_worker" > /dev/null; then
    echo -e "${YELLOW}Task worker already running.${END}"
  else
    # Staging area for catalog chunks; exported, not --env: instance start does not forward it to apptainer exec.
    export BOOM_CATALOG_DATA_PATH=/app/data/catalogs
    setsid apptainer exec --pwd /app "instance://task_worker" /app/task_worker \
      > "$(fresh_log "$LOGS_DIR/task_worker.log")" 2>&1 &
    sleep 1
    wait_healthy "Task worker" "$HEALTHCHECK_DIR/process-healthcheck.sh" "/app/task_worker" task-worker
  fi
fi

# -----------------------------
# Linker
# -----------------------------
if start_service "linker" "$2"; then
  if apptainer instance list | awk '{print $1}' | grep -xq "linker"; then
    echo && echo -e "${YELLOW}$(current_datetime) - Linker instance is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting linker instance"
    apptainer instance start \
      --bind "$BOOM_DIR/.env:/app/.env" \
      --bind "$CONFIG_FILE:/app/config.yaml" \
      "$SIF_DIR/boom.sif" linker
    sleep 3
  fi

  if pgrep -f "/app/linker" > /dev/null; then
    echo -e "${YELLOW}Linker already running.${END}"
  else
    setsid apptainer exec --pwd /app "instance://linker" /app/linker \
      > "$(fresh_log "$LOGS_DIR/linker.log")" 2>&1 &
    sleep 1
    wait_healthy Linker "$HEALTHCHECK_DIR/process-healthcheck.sh" "/app/linker" linker
  fi
fi

# -----------------------------
# GCN consumer
# -----------------------------
if start_service "gcn-consumer" "$2"; then
  if [ -z "$BOOM_GCN__CLIENT_ID" ] || [ -z "$BOOM_GCN__CLIENT_SECRET" ]; then
    echo && echo -e "${YELLOW}$(current_datetime) - No GCN credentials in .env, GCN consumer not started${END}"
  else
    if apptainer instance list | awk '{print $1}' | grep -xq "gcn_consumer"; then
      echo && echo -e "${YELLOW}$(current_datetime) - GCN consumer instance is already running${END}"
    else
      echo && echo "$(current_datetime) - Starting GCN consumer instance"
      apptainer instance start \
        --bind "$BOOM_DIR/.env:/app/.env" \
        --bind "$CONFIG_FILE:/app/config.yaml" \
        "$SIF_DIR/boom.sif" gcn_consumer
      sleep 3
    fi

    if pgrep -f "/app/gcn_consumer" > /dev/null; then
      echo -e "${YELLOW}GCN consumer already running.${END}"
    else
      setsid apptainer exec --pwd /app "instance://gcn_consumer" /app/gcn_consumer \
        > "$(fresh_log "$LOGS_DIR/gcn_consumer.log")" 2>&1 &
      sleep 1
      wait_healthy "GCN consumer" "$HEALTHCHECK_DIR/process-healthcheck.sh" "/app/gcn_consumer" gcn-consumer
    fi
  fi
fi

# -----------------------------
# Uptime Kuma
# -----------------------------
if start_service "kuma" "$2"; then
  if "$HEALTHCHECK_DIR/kuma-healthcheck.sh" 0 > /dev/null 2>&1; then
    echo && echo -e "${YELLOW}$(current_datetime) - Uptime Kuma is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting Uptime Kuma"
    mkdir -p "$PERSISTENT_DIR/kuma"
    mkdir -p "$LOGS_DIR/kuma"
    apptainer instance start \
      --bind "$PERSISTENT_DIR/kuma:/app/data" \
      --bind "$LOGS_DIR/kuma:/app/logs" \
      "$SIF_DIR/kuma.sif" kuma
    wait_healthy "Uptime Kuma" "$HEALTHCHECK_DIR/kuma-healthcheck.sh"
  fi
fi
# -----------------------------
# TEMPO inference
# -----------------------------
if start_service "tempo-inference" "$2"; then
  if apptainer instance list | awk '{print $1}' | grep -xq "tempo_inference"; then
    echo && echo -e "${YELLOW}$(current_datetime) - TEMPO inference instance is already running${END}"
  else
    echo && echo "$(current_datetime) - Starting TEMPO inference instance"
    apptainer instance start "$SIF_DIR/tempo-inference.sif" tempo_inference
    sleep 3
  fi

  if pgrep -f "uvicorn app:app --host 127.0.0.1 --port 8500" > /dev/null; then
    echo -e "${YELLOW}TEMPO inference already running.${END}"
  else
    setsid apptainer exec --cleanenv --pwd /app "instance://tempo_inference" uvicorn app:app --host 127.0.0.1 --port 8500 \
      > "$(fresh_log "$LOGS_DIR/tempo_inference.log")" 2>&1 &
    wait_healthy "TEMPO inference" "$HEALTHCHECK_DIR/tempo-inference-healthcheck.sh"
  fi
fi
