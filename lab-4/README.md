# Лабораторная № 4. Обработка заказов TechShop через Kafka

Продолжили проект TechShop из [ЛР1](../lab-1/report.md) и [ЛР3](../lab-3/report.md). Взяли существующую витрину и API из [ЛР2](../lab-2/README.md) и добавили асинхронную сборку заказа. API публикует `order.created` в `orders`, сборщики читают события в группе `order-pickers`. [Задание преподавателя](https://github.com/KeladKaal/cloud-infrastructure/blob/main-rus/lecture-4-brokers-cache/lab.md)

```mermaid
flowchart LR
    Catalog["Витрина TechShop"] -->|"POST /orders"| API["Flask API / Producer"]
    API -->|"order.created"| Orders["Kafka · orders"]
    Orders -->|"order-pickers"| Pickers["picker-1 и picker-2"]
    UI["Kafka UI"] --> Orders
    Exporter["Kafka Exporter"] --> Orders
    Prometheus --> Exporter
    Prometheus --> API
    Prometheus --> Pickers
    Grafana --> Prometheus
```

В Compose используем один брокер Apache Kafka `4.1.2` в режиме KRaft. Для опытов с партициями, offset и остановкой сборщиков достаточно одной реплики. В проекте AWS остаётся MSK с тремя брокерами по зонам, `replication.factor=3` и `min.insync.replicas=2`. Учебный стенд проверяет сохранение заказов при остановке потребителей. Отказоустойчивость Kafka требует нескольких реплик. [Образ Apache Kafka](https://kafka.apache.org/41/getting-started/docker/)

## Запуск

На VPS открываем каталог `~/techshop-lab4/lab-4`. Исходники передаём по SCP. Статические порты, имя топика, группа и задержка Worker приведены в [`.env.example`](.env.example). Для первого запуска создаём локальный `.env` со случайным паролем Grafana.

```bash
cd ~/techshop-lab4/lab-4
if [ ! -e .env ]; then
  (umask 077; printf 'GRAFANA_ADMIN_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env)
fi
sudo docker compose config -q
sudo docker compose up -d --build
sudo docker compose ps --all
sudo docker compose logs --tail=100
```

Проект называется `techshop-lab4`. `topic-init` ждёт готовности Kafka, применяет настройки и завершается с кодом `0`. Kafka слушает внутри сети Compose на `kafka:29092`, контроллер — на `29093`. Kafka, данные Prometheus и Grafana используют собственные тома проекта. Интерфейсы доступны только на `127.0.0.1` VPS. Из ЛР2 переиспользовали подход к provisioning и версии Prometheus и Grafana. Для ЛР4 запускаем их отдельно, поэтому действующий стек ЛР2 можно оставить запущенным.

Со своего компьютера открываем туннель. `SERVER_IP` заменяем адресом VPS.

```text
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18084:127.0.0.1:8084 -L 127.0.0.1:18085:127.0.0.1:8085 -L 127.0.0.1:18086:127.0.0.1:8086 -L 127.0.0.1:18087:127.0.0.1:8087 -L 127.0.0.1:13004:127.0.0.1:3004 -L 127.0.0.1:19094:127.0.0.1:9094 georgy@SERVER_IP
```

| Интерфейс | Локальный адрес |
| --- | --- |
| TechShop | [127.0.0.1:18084](http://127.0.0.1:18084/) |
| Kafka UI | [127.0.0.1:18085](http://127.0.0.1:18085/) |
| Первый сборщик | [127.0.0.1:18086](http://127.0.0.1:18086/) |
| Второй сборщик, профиль `sale` | [127.0.0.1:18087](http://127.0.0.1:18087/) |
| Grafana, просмотр дашборда | [TechShop Kafka](http://127.0.0.1:13004/d/techshop-kafka) |
| Prometheus | [Targets](http://127.0.0.1:19094/targets) · [Alerts](http://127.0.0.1:19094/alerts) |

Для остановки используем `sudo docker compose --profile sale stop`. Для повторного запуска используем `sudo docker compose up -d --build`, а для запуска обоих сборщиков добавляем `--profile sale`. Данные остаются в томах.

## Событие и подтверждение обработки

`POST /orders` формирует `order_id` и публикует JSON с `event_type`, `order_id`, `product_id`, `quantity` и `created_at` в UTC. Ключ — `order_id`. Kafka сохраняет порядок внутри партиции. При увеличении числа партиций распределение ключей может измениться. Producer использует `acks=all`, идемпотентную отправку и ограниченные повторные попытки. API возвращает `201` и координаты сообщения после подтверждения. При ошибке подтверждения отдаёт `503`. Без `KAFKA_BOOTSTRAP_SERVERS` API работает в прежнем режиме ЛР2.

Worker подбирает заказ с учебной задержкой, затем синхронно фиксирует следующий offset. Страница показывает назначенные партиции и последние обработанные сообщения. При остановке в ходе обработки offset остаётся прежним. Событие можно получить повторно. Осознанно пропускаем сообщение неподдерживаемого формата и фиксируем это в журнале. [Подтверждения и offsets в клиенте Kafka](https://docs.confluent.io/kafka-clients/python/current/index.html)

## Эксперименты

Один заказ оформляем кнопкой «Заказать». Для серии используем `python3 scripts/orders.py --count 12` на VPS. Скрипт отправляет до 30 обычных заказов и показывает `order_id`, партицию и offset.

| Сценарий | Как повторить и что смотреть |
| --- | --- |
| Распродажа | Применяем конфиг `scenarios/sale.yml`, в котором три партиции. Отправляем серию и сравниваем страницы сборщиков. Затем останавливаем второй экземпляр и применяем базовый конфиг с одной партицией. В журнале `topic-init` смотрим `requested_partitions`, `actual_partitions` и `decrease_ignored`. Kafka позволяет увеличить число партиций существующего топика. При уменьшении пришлось бы переехать на другой топик. |
| Второй сборщик | На новом топике с одной партицией запускаем профиль `sale` без файла `scenarios/sale.yml`. В Kafka UI открываем `Consumers → order-pickers`. Сверяем участников, назначение партиций и обработанные заказы на страницах `picker-1` и `picker-2`. Внутри одной группы партиция назначается одному участнику, лишний сборщик ждёт. |
| Остановка сборщиков | Останавливаем `worker` и `worker-2` и создаём 12 заказов. В Kafka UI смотрим рост lag для `order-pickers`. После запуска сборщиков сверяем `order_id` и offsets на их страницах и ждём снижения lag до нуля. |
| Жалоба на заказ | Запоминаем `order_id`, партицию и offset из витрины. В `Topics → orders → Messages` находим сообщение по партиции и offset и сверяем ключ. Если зафиксированный offset группы в этой партиции больше offset заказа, группа уже прошла сообщение. Результат сборки проверяем по странице Worker. |
| Повторное чтение | В изолированной ЛР4 останавливаем оба Worker. В Kafka UI идём в `Consumers → order-pickers`. В верхнем меню группы открываем `Reset offset`, выбираем `orders`, `EARLIEST` и все партиции через `Select All`. Нажимаем `Reset Offsets`. Запускаем сборщиков и сверяем прежние `order_id` и offsets. Kafka хранит сообщения по правилам retention отдельно от позиции потребителя, поэтому их можно прочитать повторно. |
| Удаление старых данных | После остальных опытов применяем `scenarios/retention.yml`. Он задаёт retention `20000` мс и время сегмента `3000` мс. Публикуем заказы, затем отправляем ещё несколько в тех же партициях для закрытия старых сегментов. В `Topics → orders → Overview` сравниваем `First Offset` до и после. Удаление сегментов идёт фоново по времени хранения, оно не зависит от того, прочитала ли их группа. Затем применяем базовый Compose. |

```bash
# Два сборщика при текущей конфигурации топика
sudo docker compose --profile sale up -d worker-2

# Увеличение до трёх партиций и возврат базового конфига
sudo docker compose -f docker-compose.yml -f scenarios/sale.yml --profile sale up -d
sudo docker compose --profile sale stop worker-2
sudo docker compose up -d

# Остановка и запуск сборщиков для проверки очереди и повторного чтения
sudo docker compose --profile sale stop worker worker-2
sudo docker compose --profile sale up -d worker worker-2

# Короткое хранение и возврат к двум дням
sudo docker compose -f docker-compose.yml -f scenarios/retention.yml up -d topic-init
sudo docker compose -f docker-compose.yml -f scenarios/retention.yml wait topic-init
# После эксперимента
sudo docker compose up -d topic-init
```

## Мониторинг

Kafka Exporter отдаёт lag по группе и партициям, а приложение и Worker — счётчики подтверждённых публикаций, обработок и ошибок. Доступность Kafka проверяем запросом метаданных из API. В Grafana есть четыре панели — lag, число опубликованных и обработанных заказов за минуту, доступность Kafka и ошибки. Правила загружает Prometheus. [Метрики Kafka Exporter](https://github.com/danielqsj/kafka_exporter/blob/v1.9.0/README.md)

| Алерт | Условие | Что помогает заметить |
| --- | --- | --- |
| `HighConsumerLag` | `kafka_consumergroup_lag_sum > 6` в течение 15 с | Накопились заказы. Сборщики стоят или обрабатывают меньше, чем поступает. |
| `KafkaUnavailable` | `techshop_kafka_reachable = 0` в течение 10 с | API не может получить метаданные от брокера. Это проверка подключения из API. |
| `OrderPublishErrors` | Увеличился `techshop_kafka_publish_total{result="error"}` за минуту | Есть заказы, которые брокер не подтвердил. Нужно проверить доступность и журнал API. |

## Результаты проверок

Проверили стенд на VPS 15 декабря 2026 года. [Результаты запросов и проверок](results/verification.json)

| Проверка | Что получили |
| --- | --- |
| Одна партиция и два сборщика | `picker-1` получил партицию 0 и обработал три заказа. `picker-2` вступил в группу и остался без назначения. |
| Три партиции | `picker-1` получил партиции 0 и 1 и обработал 13 из 20 заказов. `picker-2` получил партицию 2 и обработал 7. При остановке `picker-2` первому сборщику назначились все три партиции. После запуска второго распределение вернулось. При возврате базового конфига `topic-init` показал, что запросили одну партицию, а фактически осталось три. |
| Остановка сборщиков | При выключенных Worker приняли 12 заказов, lag вырос до 12, `HighConsumerLag` перешёл в `firing`. После запуска сборщики обработали все 12, lag вернулся к нулю. |
| Проверка заказа | Витрина и Kafka UI показали заказ `c995ee5d7989` в партиции 0 с offset 2. Зафиксированная позиция группы в этой партиции была 12. При повторном чтении сверили тот же ID и offset в данных сборщика. |
| Сброс offsets | В Kafka UI выбрали `EARLIEST` для всех партиций. Lag вырос с 0 до 38. После запуска оба Worker повторно обработали все 38 сообщений. |
| Короткий retention | При retention 20 с и времени сегмента 3 с подтвердили обработку серии из 12 заказов. Затем минимальные offsets выросли с `0 / 0 / 0` до `21 / 17 / 12`. Они прошли offsets всех сообщений этой серии, то есть Kafka удалила уже прочитанные записи. |
| Публикация при недоступном брокере | Остановили только Kafka ЛР4. API вернул HTTP `503`, число заказов в API осталось прежним. В Prometheus сработали `KafkaUnavailable` и `OrderPublishErrors`. После запуска брокера опубликовали и обработали ещё шесть заказов. |

Отдельно проверили Compose ЛР2 и собрали её образ приложения без Kafka. В изолированной проверке сработали каталог, создание и чтение заказа, `/healthz`, `/readyz`, демонстрационный HTTP 500 и `/metrics`. Действующий стенд ЛР2 продолжил отвечать на проверки.

На VPS с Ubuntu 24.04.5 LTS проверили Docker `29.10.2` и Compose `v5.8.1`. В трёх замерах после восстановления восемь контейнеров занимали суммарно около 1,47 ГиБ RAM. Загрузка колебалась от 23% до 91% одного ядра, а три тома заняли около 118 МиБ. Оставили стенд с двумя сборщиками и обычным retention в два дня.

## Скриншоты

| Что видно | Снимки |
| --- | --- |
| Витрина показывает подтверждение публикации | [Заказ в TechShop](screenshots/techshop-order.jpg) |
| Оба сборщика и их партиции | [picker-1](screenshots/picker-1.jpg) · [picker-2](screenshots/picker-2.jpg) |
| Три партиции и данные заказа | [Топик `orders`](screenshots/kafka-topic-partitions.jpg) · [Сообщение по `order_id`](screenshots/kafka-order.jpg) |
| Очередь при остановке и повторное чтение | [Lag 12](screenshots/kafka-consumer-lag.jpg) · [Выбор `EARLIEST`](screenshots/kafka-reset-earliest.jpg) · [Lag 38 после сброса](screenshots/kafka-reset-result.jpg) |
| Истечение retention и мониторинг | [Offsets после удаления и возврата обычного retention](screenshots/kafka-retention.jpg) · [Дашборд Grafana](screenshots/grafana-kafka.jpg) |

## Чек-лист

- [x] Переиспользовали TechShop и добавили отдельный Worker с Dockerfile.
- [x] Описали Kafka KRaft, топик, параметры и Kafka UI в Compose.
- [x] Проверили увеличение числа партиций, два экземпляра в одной группе и накопление заказов при остановке Worker.
- [x] Нашли заказ в Kafka UI, сбросили offsets и проверили удаление прочитанных сообщений по retention.
- [x] Собрали дашборд из живых метрик и обосновали три правила.
- [x] Подтвердили срабатывание всех трёх алертов в учебных опытах.
- [x] Проверили приложение ЛР2 без включённой Kafka.
- [x] Приложили скриншоты фактического стенда.
