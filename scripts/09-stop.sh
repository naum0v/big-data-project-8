#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
echo 'Остановка lab8-weather'
dc stop -t 60
dc ps -a
