#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
sudo -v
ch --multiquery < ../sql/10-init-all.sql
ch --query "SELECT database, name, engine FROM system.tables
    WHERE database IN ('staging','storage','data_marts') ORDER BY database,name FORMAT PrettyCompact"
echo 'Схема готова.'
