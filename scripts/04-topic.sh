#!/usr/bin/env bash
source "$(dirname -- "$0")/common.sh"
kafka_cli topics --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
info=$(kafka_cli topics --describe --topic "$topic")
echo "$info"
grep -Eq 'PartitionCount:[[:space:]]*3([[:space:]]|$)' <<< "$info" ||
    fail 'У существующего топика другое число партиций. Данные не меняли.'
grep -Eq 'ReplicationFactor:[[:space:]]*1([[:space:]]|$)' <<< "$info" ||
    fail 'Проверь фактор репликации топика.'
