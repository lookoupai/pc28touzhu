#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
SYSTEMD_SOURCE_DIR="${PROJECT_ROOT}/deploy/systemd"
SYSTEMD_TARGET_DIR="/etc/systemd/system"
ENV_FILE="${PROJECT_ROOT}/.env"

BASE_SERVICES=(
    pc28touzhu-platform.service
    pc28touzhu-source-sync.service
    pc28touzhu-auto-trigger.service
    pc28touzhu-pc28-auto-settlement.service
    pc28touzhu-alert-notifier.service
    pc28touzhu-telegram-bot.service
    pc28touzhu-telegram-report.service
    pc28touzhu-rule-lab.service
)
EXECUTOR_TEMPLATE="pc28touzhu-telegram-executor@.service"

usage() {
    cat <<EOF
用法:
  sudo "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" up [executor_id]
  sudo "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" restart [executor_id]
  sudo "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" down [executor_id]
  sudo "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" sync
  "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" status [executor_id]
  "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" logs [executor_id]

说明:
  - 默认管理 platform + source-sync + auto-trigger + auto-settlement + alert + telegram-bot + telegram-report + rule-lab 八个服务
  - 传入 executor_id 后会额外管理对应执行器实例
  - 例如: sudo "${PROJECT_ROOT}/deploy/systemd/pc28ctl.sh" up "executor-001"
EOF
}

require_root() {
    if [[ "${EUID}" -ne 0 ]]; then
        echo "此命令需要 root 权限，请使用 sudo 运行。" >&2
        exit 1
    fi
}

require_env_file() {
    if [[ ! -f "${ENV_FILE}" ]]; then
        echo "缺少配置文件: ${ENV_FILE}" >&2
        exit 1
    fi
}

executor_service_name() {
    local executor_id="${1:-}"
    if [[ -z "${executor_id}" ]]; then
        return 1
    fi
    printf "pc28touzhu-telegram-executor@%s.service\n" "${executor_id}"
}

collect_services() {
    local executor_id="${1:-}"
    printf "%s\n" "${BASE_SERVICES[@]}"
    if [[ -n "${executor_id}" ]]; then
        executor_service_name "${executor_id}"
    fi
}

sync_units() {
    require_root
    require_env_file
    if [[ ! -d "${PROJECT_ROOT}/data/rule_lab" ]]; then
        install -d -o www -g www -m 0750 "${PROJECT_ROOT}/data/rule_lab"
    fi
    local unit
    for unit in "${BASE_SERVICES[@]}" "${EXECUTOR_TEMPLATE}"; do
        cp -f "${SYSTEMD_SOURCE_DIR}/${unit}" "${SYSTEMD_TARGET_DIR}/${unit}"
    done
    systemctl daemon-reload
}

status_units() {
    local executor_id="${1:-}"
    mapfile -t services < <(collect_services "${executor_id}")
    systemctl status "${services[@]}" --no-pager -l || true
}

logs_units() {
    local executor_id="${1:-}"
    mapfile -t services < <(collect_services "${executor_id}")
    local journal_args=()
    local service
    for service in "${services[@]}"; do
        journal_args+=("-u" "${service}")
    done
    journalctl "${journal_args[@]}" -f
}

up_units() {
    local executor_id="${1:-}"
    sync_units
    mapfile -t services < <(collect_services "${executor_id}")
    systemctl enable --now "${services[@]}"
    status_units "${executor_id}"
}

restart_units() {
    local executor_id="${1:-}"
    sync_units
    mapfile -t services < <(collect_services "${executor_id}")
    systemctl restart "${services[@]}"
    status_units "${executor_id}"
}

down_units() {
    require_root
    local executor_id="${1:-}"
    mapfile -t services < <(collect_services "${executor_id}")
    systemctl stop "${services[@]}"
    status_units "${executor_id}"
}

COMMAND="${1:-}"
EXECUTOR_ID="${2:-}"

case "${COMMAND}" in
    up)
        up_units "${EXECUTOR_ID}"
        ;;
    restart)
        restart_units "${EXECUTOR_ID}"
        ;;
    down)
        down_units "${EXECUTOR_ID}"
        ;;
    sync)
        sync_units
        ;;
    status)
        status_units "${EXECUTOR_ID}"
        ;;
    logs)
        logs_units "${EXECUTOR_ID}"
        ;;
    ""|-h|--help|help)
        usage
        ;;
    *)
        echo "不支持的命令: ${COMMAND}" >&2
        usage
        exit 1
        ;;
esac
