# Обратная запись в MinIO, когда ELMA365 пишет прямо в новое S3

Решение владельца от 2026-12-30. Дополняет [rollback.md](rollback.md): там после переключения ELMA365 остаётся в облаке и ходит в новое S3 через `minio2`. Здесь ELMA365 переезжает на площадку и пишет в новое S3 напрямую, поэтому шлюз с журналом стоит на ВМ нового S3.

```
площадка (ВМ нового S3)                                          облако (minio2)
ELMA365 ─► nginx :9443 ─ GET, HEAD, другие бакеты ─► SeaweedFS
                       └ PUT, POST, DELETE s3elma365 ─► шлюз :9110 ─► SeaweedFS
                                                         │ journal-site.db
                                                         └ обработчик ─► 127.0.0.1:19000 ══ SSH ══► MinIO 127.0.0.1:9000
прямой обработчик minio2 ─► nginx :9443 ─► SeaweedFS (мимо шлюза)
```

Зацикливания нет: каждый обработчик пишет в чужое хранилище мимо его шлюза, и эта запись не попадает в журнал. Рабочей в каждый момент должна быть одна ELMA365: если обе изменят один ключ, останется случайная версия.

**Цена.** Шлюз стоит на пути записи: пока он не работает, новые файлы получают `502`, чтение идёт. Недоступность облака запись не задерживает, растёт только очередь. Удаления тоже переносятся в MinIO, это копия для возврата, а не резервная копия.

**Базы.** Возврат в облако требует ещё и данных PostgreSQL и MongoDB, созданных на площадке. Эта схема переносит только файлы.

## Проверено на стенде

2026-12-30, Docker: MinIO `RELEASE.2025-09-07`, SeaweedFS 4.48, nginx 1.28 с TLS, конфиги `deploy/site/`, туннель через порт 9443, на стороне площадки Python 3.14. systemd на стенде не было. Содержимое, метаданные и теги сторон совпали:

- в обоих направлениях сразу; запись, перезапись, удаление, `DeleteObjects`, копия, теги, multipart, подписанный `PUT`;
- после обрыва связи с облаком, обрыва туннеля, `kill -9` шлюза и обработчика;
- после полного цикла: окно, работа на площадке, возврат в облако, новая запись в облаке.

Проверки `kill -9` и встречной записи шли до добавления TLS, с простой пересылкой TCP вместо туннеля; полный цикл и обрыв туннеля повторены в итоговой схеме. Ключ туннеля не смог выполнить команду, открыть порт ВМ через `-L` и занять другой порт через `-R`. С чужого адреса путь туннеля отвечает `403`.

## 1. Установка (за несколько дней до окна)

Команды от root. `MINIO2_PUBLIC_IP` — внешний адрес `minio2`.

**1.1. Сеть.** Новый порт не нужен. Туннель идёт через порт, по которому `minio2` уже пишет в новое S3: SSH внутри HTTPS, отдельный путь `/.s3gw-tunnel` в том же nginx. Остальные запросы он не затрагивает. Путь открыт только адресу `minio2`, дальше доступ ограничивает SSH-ключ.

**1.2. Шлюз на ВМ.** Нужен Python 3.11 или новее (тесты проходят и на 3.14) и доступ к GitHub и PyPI.

```bash
apt install -y sqlite3 python3-venv
useradd --system --home /var/lib/s3gw --shell /usr/sbin/nologin s3gw
install -d -o s3gw -m 700 /var/lib/s3gw /etc/s3gw /backup/s3gw
[ -d /opt/elma365_s3_migrator ] || git clone https://github.com/laktes1/elma365_s3_migrator /opt/elma365_s3_migrator
cd /opt/elma365_s3_migrator && git pull --ff-only
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
install -o s3gw -m 600 deploy/site/s3gw.env.example /etc/s3gw/s3gw.env    # вписать два секрета
cp deploy/systemd/s3gw-gateway.service deploy/systemd/s3gw-handler.service \
   deploy/systemd/s3gw-journal-backup.service deploy/systemd/s3gw-journal-backup.timer \
   deploy/site/s3gw-wstunnel.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now s3gw-gateway s3gw-journal-backup.timer s3gw-wstunnel
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:9110/s3elma365/    # 403: SeaweedFS ответил через шлюз
```

Секрет `s3gw-read` взять из `/etc/seaweedfs/s3.json`. Пользователя `s3gw-dst-minio` создать на `minio2` по PIPELINE.md, C0.2.

**1.3. nginx на ВМ.** Прямой обработчик продолжает писать мимо шлюза, миграцию это не останавливает.

```bash
cp -a /etc/nginx/conf.d/new-s3.conf /root/new-s3.conf.before-site
cp /opt/elma365_s3_migrator/deploy/site/s3gw-site.conf /etc/nginx/conf.d/       # вписать MINIO2_PUBLIC_IP
cp /opt/elma365_s3_migrator/deploy/site/s3gw-site-location.conf /etc/nginx/snippets/   # и сюда MINIO2_PUBLIC_IP
sed -i 's#^    location / {#    include /etc/nginx/snippets/s3gw-site-location.conf;\n\n&#' /etc/nginx/conf.d/new-s3.conf
diff /root/new-s3.conf.before-site /etc/nginx/conf.d/new-s3.conf     # добавлены только include и пустая строка
nginx -t && systemctl reload nginx
```

Откат до переезда: вернуть `new-s3.conf.before-site`, убрать `s3gw-site.conf`, `nginx -t && systemctl reload nginx`.

**1.4. Туннель.** На `minio2`:

```bash
useradd --system --home /etc/s3gw-tunnel --shell /usr/sbin/nologin s3tunnel
install -d -o s3tunnel -m 700 /etc/s3gw-tunnel
sudo -u s3tunnel ssh-keygen -t ed25519 -N '' -f /etc/s3gw-tunnel/id_ed25519
cat /etc/s3gw-tunnel/id_ed25519.pub       # открытый ключ, его на ВМ
```

На ВМ:

```bash
useradd --system --create-home --home-dir /var/lib/s3tunnel --shell /usr/sbin/nologin s3tunnel
install -d -o s3tunnel -m 700 /var/lib/s3tunnel/.ssh
echo '<открытый ключ>' > /var/lib/s3tunnel/.ssh/authorized_keys
chown s3tunnel /var/lib/s3tunnel/.ssh/authorized_keys && chmod 600 /var/lib/s3tunnel/.ssh/authorized_keys
cp /opt/elma365_s3_migrator/deploy/site/sshd-s3tunnel.conf /etc/ssh/sshd_config.d/60-s3tunnel.conf
sshd -t && systemctl reload ssh             # текущую сессию не закрывать, пока не проверен новый вход
sshd -T -C user=s3tunnel,host=x,addr=127.0.0.1 | grep -E '^(allowtcpforwarding|permitopen|permitlisten|forcecommand)'
awk '{print "s3-vm", $1, $2}' /etc/ssh/ssh_host_ed25519_key.pub     # строка для known_hosts на minio2
```

На `minio2` (сначала `git -C /opt/elma365_s3_migrator pull --ff-only`):

```bash
echo '<строка s3-vm ... с ВМ>' > /etc/s3gw-tunnel/known_hosts
cp /opt/elma365_s3_migrator/deploy/site/ssh_config /etc/s3gw-tunnel/      # вписать адрес из DST_ENDPOINT
cp /opt/elma365_s3_migrator/deploy/site/s3gw-tunnel.service /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now s3gw-tunnel
```

На ВМ: `curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:19000/minio/health/live` даёт `200`.

**Список файлов у MinIO не запрашивать** ни через туннель, ни на `minio2`: `ListObjectsV2`, `mc ls`, `mc find`, `mc du`, даже с `max-keys=1`. Бакет плоский, и MinIO читает его каталог целиком на всех дисках; отключение клиента чтение не прерывает, отменить его можно только перезапуском MinIO. 2026-12-30 один такой запрос поднял нагрузку `minio2` до 60–75, MinIO перезапустили. Обработчик и `verifykeys` списков не запрашивают. Проверять только отдельные ключи (`HEAD`, `GET`), имена брать из SeaweedFS.

**1.5. Проверка до окна.** Ниже `RUN` — запуск команд `s3gw` от его пользователя, как в PIPELINE.md. По решению владельца до переезда с площадки в облако ничего не пишется: `s3gw-handler` на ВМ выключен, проверки только читают.

1. ELMA365 в облаке продолжает писать, а `intents` в журнале ВМ не растёт: `$RUN s3gw.state | jq .counters`. Если растёт, `MINIO2_PUBLIC_IP` в map неверный.
2. Взять из SeaweedFS имена трёх файлов и прочитать их ключами `DST_*` через туннель: содержимое совпадает.
3. `systemctl is-enabled s3gw-handler` на ВМ: `disabled`.

## 2. Окно

1. `minio2`: `cutover.sh freeze`, `drain`, `verify`. `switch` и `open` не выполнять. **Запрет записи в облаке оставить**: он не даст случайно запущенной облачной ELMA365 менять файлы.
2. `minio2`: `systemctl disable --now s3gw-handler s3gw-bulk`. Шлюз, nginx и туннель работают дальше.
3. ВМ: `systemctl enable --now s3gw-handler`. Сделать до первого запуска ELMA365 на площадке. Записать время — `T_SITE`. Здесь обратная запись впервые идёт в боевой MinIO: ключом `elma365` с площадки записать, перезаписать и удалить объект `s3gw-probe/1`, после каждого шага сверить его в MinIO.
4. После проверки ELMA365 на площадке: очередь пуста, `$RUN s3gw.verifykeys --since <T_SITE − 1 мин>` даёт `mismatched: 0`.

## 3. Пока поддерживается возврат

На ВМ следить за `$RUN s3gw.state`: `backlog` близок к нулю, `backlog_oldest` не старше минут, `error_keys` и `stuck_intents` 0. Нужны оповещения на остановку `s3gw-gateway` (не сохраняются новые файлы) и на рост очереди (копия в облаке отстаёт).

## 4. Возврат в облако

1. Остановить ELMA365 на площадке.
2. ВМ: `touch /var/lib/s3gw/read-only`, затем `$RUN s3gw.state --wait-drained 900` и `$RUN s3gw.verifykeys --since <T_SITE − 1 мин>`: `drained: true`, `error_keys: 0`, `mismatched: 0`.
3. ВМ: `systemctl disable --now s3gw-handler`.
4. Вернуть в облако базы (отдельная процедура).
5. `minio2`: `cutover.sh undo` снимает запрет записи; `systemctl enable --now s3gw-handler` возобновляет обмен в прямую сторону.
6. Запустить ELMA365 в облаке: открыть старый файл и файл, созданный на площадке, загрузить новый.

Если площадка недоступна и дренаж невозможен, в MinIO не хватает только очереди на момент аварии: ключи из `journal-site.db` в состояниях `dirty`, `uncertain`, `syncing`, `error`. Журнал лежит на той же ВМ, поэтому `backlog` надо видеть в мониторинге заранее.

## 5. Завершение

Когда возврат больше не нужен: остановить обработчик и туннель, вернуть `new-s3.conf` без `include`, убрать `s3gw-wstunnel`, `60-s3tunnel.conf` и пользователя `s3tunnel`.
