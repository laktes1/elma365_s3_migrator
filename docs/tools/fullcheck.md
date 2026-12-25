# Полная сверка без листинга MinIO (`s3gw.fullcheck`)

Замена сверки C1, когда ListObjectsV2 источника непригоден: на плоском бакете в 12 млн ключей MinIO обходит весь каталог на каждую страницу (~45 минут CPU). Ключи источника берутся с дисков, листится только новое S3. Оба хранилища только читаются.

| Шаг | Что доказывает | Независим от `bulk.db` и журнала |
|---|---|---|
| Ключи с диска против листинга нового S3 | полнота: ничего не потеряно, лишнего нет | да |
| Размер (и MD5, где есть) в новом S3 против записанных при копировании | в новом S3 лежит то, что копировали | нет |
| HEAD с обеих сторон, случайные 20 000 ключей | размеры и ETag против самого MinIO | да |
| GET с обеих сторон, 2000 ключей (до половины — multipart), SHA-256 и метаданные | содержимое, `Content-Type`, `x-amz-meta-*` | да |

Отличие от C1: размер и ETag каждого ключа не сверяются с живым MinIO, только с записью о копировании; с MinIO сверяется выборка. Теги не проверяются.

## Запуск на `minio2`, от root

`$RUN` — как в [PIPELINE.md](../../PIPELINE.md). Перенос (`s3gw-bulk`) закончен, обработчик работает. Нужно ~5 ГБ на диске `/var/lib/s3gw` и ещё ~3 ГБ в `/var/tmp`. Шаг 1 читает каталоги двух дисков MinIO ~20 минут: лучше вечером.

```bash
D=/var/lib/s3gw/check; install -d -o s3gw -m 700 $D
systemd-run --unit=check-keys bash /opt/elma365_s3_migrator/scripts/keys_from_disk.sh $D/keys.txt /var/lib/minio/pool1/data1/minio/s3elma365 /var/lib/minio/pool1/data2/minio/s3elma365
journalctl -u check-keys -f -o cat                     # ждать «ключей: N»
chown s3gw $D/keys.txt
systemd-run --unit=check-list -p User=s3gw -p EnvironmentFile=/etc/s3gw/s3gw.env -p WorkingDirectory=/opt/elma365_s3_migrator /opt/elma365_s3_migrator/.venv/bin/python -m s3gw.fullcheck list-dst --db $D/check.db
journalctl -u check-list -f -o cat                     # ждать JSON с keys и bytes
$RUN s3gw.fullcheck compare --db $D/check.db --src-keys $D/keys.txt --out-dir $D/out
$RUN s3gw.state --wait-drained 600 | jq '{drained, backlog, error_keys, stuck_intents}'
$RUN s3gw.verifykeys --keys-file $D/out/candidates.txt     # mismatched: 0
$RUN s3gw.verifykeys --keys-file $D/out/sample-head.txt    # mismatched: 0
$RUN s3gw.fullcheck content --keys-file $D/out/sample-content.txt   # mismatched: 0
```

Числа `candidates` в отчёте `compare` — не ошибки: пока снимались два списка, ELMA365 продолжала писать. Решает `verifykeys`. Файл, который меняют прямо во время проверки, может дать расхождение: повторить `verifykeys` по этим ключам.

Норма: `mismatched: 0` три раза, `drained: true`, `error_keys: 0`, а в `bulk_jobs` нет `pending`, `claimed`, `retry`, `error`. Настоящие расхождения сначала разобрать и только потом отдавать обработчику (`verifykeys --mark-dirty`): он приведёт новое S3 к MinIO, в том числе удалит лишнее.
