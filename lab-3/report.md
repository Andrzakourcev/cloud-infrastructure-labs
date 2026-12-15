# Лабораторная № 3. Сетевая архитектура TechShop

Продолжили [проект из лабораторной № 1](../lab-1/report.md). TechShop обслуживает покупателей в Германии. Витрина показывает каталог, API принимает заказы, PostgreSQL хранит данные, а Worker получает события заказов из Kafka. Для будущего развёртывания используем AWS Frankfurt (`eu-central-1`). В этой работе проверили архитектуру по таблицам и схеме. Развёртывание в AWS в работу не входило. [Задание преподавателя](https://github.com/KeladKaal/cloud-infrastructure/blob/main-rus/lecture-3-cloud-networking/lab.md)

## 1. Обоснование CIDR

Сохранили VPC `10.72.0.0/16` из первой работы. Блок даёт 65 536 адресов. На три зональных диапазона уходит по 4096 адресов, остальное остаётся в резерве. Выделили `10.72.0.0/20` для A, `10.72.16.0/20` для B и `10.72.32.0/20` для C.

Диапазон VPC от `10.72.0.0` до `10.72.255.255` не пересекается с сетью офиса и склада `10.20.0.0/16` и тестовой VPC `10.80.0.0/16`. Зональные диапазоны лежат внутри VPC и не пересекаются между собой. С учётом пяти адресов, которые AWS резервирует в каждой подсети, в `/26` можно использовать 59 адресов, а в `/24` — 251. [Адресация подсетей AWS](https://docs.aws.amazon.com/vpc/latest/userguide/subnet-sizing.html)

## 2. Подсети и маршруты

| Зона AWS | Подсеть | CIDR | Тип | Таблица | Маршрут по умолчанию |
| --- | --- | --- | --- | --- | --- |
| A · `euc1-az1` | `public-a` | `10.72.0.0/26` | public | `rt-public` | `0.0.0.0/0` → IGW |
| A · `euc1-az1` | `app-a` | `10.72.1.0/24` | private | `rt-app-a` | `0.0.0.0/0` → `NAT-A` |
| A · `euc1-az1` | `data-a` | `10.72.2.0/26` | data | `rt-data-a` | `0.0.0.0/0` → `NAT-A` |
| B · `euc1-az2` | `public-b` | `10.72.16.0/26` | public | `rt-public` | `0.0.0.0/0` → IGW |
| B · `euc1-az2` | `app-b` | `10.72.17.0/24` | private | `rt-app-b` | `0.0.0.0/0` → `NAT-B` |
| B · `euc1-az2` | `data-b` | `10.72.18.0/26` | data | `rt-data-b` | `0.0.0.0/0` → `NAT-B` |
| C · `euc1-az3` | `public-c` | `10.72.32.0/26` | public | `rt-public` | `0.0.0.0/0` → IGW |
| C · `euc1-az3` | `app-c` | `10.72.33.0/24` | private | `rt-app-c` | `0.0.0.0/0` → `NAT-C` |
| C · `euc1-az3` | `data-c` | `10.72.34.0/26` | data | `rt-data-c` | `0.0.0.0/0` → `NAT-C` |

Во всех семи таблицах маршрут `10.72.0.0/16` → `local` оставляет внутренний трафик в VPC. Например, API из `app-b` обращается к PostgreSQL в `data-a` по `local`, а к внешнему HTTPS-сервису — через `NAT-B`. В подсетях данных оставили зональный NAT, чтобы при необходимости разрешить исходящее соединение к внешнему адресу. Правила RDS и MSK ограничивают их трафик пределами VPC. Endpoint подходит для доступа к конкретному сервису AWS. [Маршрутизация VPC](https://docs.aws.amazon.com/vpc/latest/userguide/VPC_Route_Tables.html) · [NAT Gateway](https://docs.aws.amazon.com/vpc/latest/userguide/nat-gateway-basics.html)

## 3. Схема сети

![VPC TechShop с тремя зонами, ALB, IGW и зональными NAT](../lab-1/scheme/vpc.svg)

Для подсетей и размещения компонентов используем общую SVG-схему из ЛР1. Ниже показали, куда направляется HTTPS-трафик после разрешения имени в Route 53.

```mermaid
flowchart LR
    Browser["Браузер"] --> CDN["CloudFront"]
    CDN --> ALB["Публичный ALB"]
    ALB -->|"/api и /orders с вложенными путями"| API["tg-api"]
    ALB -->|"Остальные пути"| Web["tg-frontend"]
```

## 4. Балансировка, DNS и статика

Выбрали один публичный ALB уровня L7 в трёх зонах. Он читает путь HTTP-запроса и выбирает целевую группу. В обеих группах используем Round Robin и межзональное распределение. Запросы распределяются между работоспособными однотипными экземплярами. [Правила слушателей ALB](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/listener-rules.html) · [Целевые группы ALB](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-target-groups.html)

| Приоритет | Условие слушателя | Действие | Примеры |
| --- | --- | --- | --- |
| — | `HTTP:80` | Перенаправление `301` на `HTTPS:443` | HTTP-запрос к ALB |
| 10 | `HTTPS:443`, `/api` и `/api/*` | В `tg-api` по `HTTPS:8443` | `/api`, `/api/v1/products?q=keyboard` |
| 20 | `HTTPS:443`, `/orders` и `/orders/*` | В `tg-api` по `HTTPS:8443` | `/orders`, `/orders/42` |
| По умолчанию | Остальные пути на `HTTPS:443` | В `tg-frontend` по `HTTPS:8443` | `/catalog`, `/account/orders`, `/assets/main.css`, `/orders-history` |

| Группа | Health check | Интервал | Тайм-аут | Пороги |
| --- | --- | --- | --- | --- |
| `tg-frontend` | `GET /healthz`, HTTPS на `8443`, ответ `200` | 15 с | 5 с | 2 успешных / 2 неуспешных |
| `tg-api` | `GET /readyz`, HTTPS на `8443`, ответ `200` | 15 с | 5 с | 2 успешных / 2 неуспешных |

При потере одной цели запросы переходят на оставшиеся здоровые цели группы. Для отдельного сервиса поверх TCP подошёл бы NLB уровня L4. Для PostgreSQL используем DNS-имя RDS. Переключением и репликацией управляет RDS. [Health checks ALB](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/target-group-health-checks.html) · [Переключение RDS Multi-AZ](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.MultiAZ.Failover.html)

В Route 53 запись Alias `shop.techshop.example` указывает на CloudFront, а `origin.techshop.example` — на ALB. Имена условные. CloudFront обращается к origin по HTTPS. Сертификат для домена магазина в CloudFront выпускаем через ACM в `us-east-1`, сертификат ALB — в `eu-central-1` для origin и имени магазина. Слушатель ALB применяет те же правила по пути при любом из этих имён. [DNS для CloudFront](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/routing-to-cloudfront-distribution.html) · [HTTPS от CloudFront до origin](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/using-https-cloudfront-to-custom-origin.html) · [Сертификаты CloudFront](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cnames-and-https-requirements.html)

| Правило CloudFront | Что передаём и кэшируем |
| --- | --- |
| `/assets/*` | `GET` и `HEAD`. CSS, JS и изображения версионируем в имени файла. Для них витрина отдаёт `Cache-Control: public, max-age=86400`. В CloudFront минимальный TTL и TTL по умолчанию — 0, максимальный — 86 400 с. |
| Остальные пути | `CachingDisabled`. Разрешаем методы API. С `AllViewer` передаём заголовки, cookie и параметры запроса. Для ответов корзины и заказов API задаёт `Cache-Control: no-store`. |

Так статика загружается с ближайшего узла CDN, а цены, корзина и заказы остаются актуальными. Для настраиваемых кодов ошибок CloudFront задаём минимальный TTL 0. [Политики кэша](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cache-key-understand-cache-policy.html) · [Политики запросов к origin](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/using-managed-origin-request-policies.html) · [TTL ошибок CloudFront](https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/custom-error-pages-expiration.html)

## 5. Связность и резервирование

Один управляемый IGW подключён к VPC. В каждой публичной подсети размещаем узел ALB и зональный публичный NAT Gateway с Elastic IP. У экземпляров витрины, API, Worker, RDS и брокеров MSK публичных IP нет. NAT пропускает исходящие подключения и ответы на них. Worker получает обновления через NAT и читает Kafka по приватным адресам. [NAT Gateway](https://docs.aws.amazon.com/vpc/latest/userguide/nat-gateway-basics.html)

| Сценарий отказа | Что предусмотрели |
| --- | --- |
| Остановилась цель ALB | После неудачных health checks оставшиеся цели продолжают принимать трафик. Auto Scaling заменяет неисправный экземпляр. |
| Недоступен NAT одной зоны | Выход из этой зоны прерывается. Остальные зоны выходят через свои NAT. |
| Недоступна одна зона | Витрина, API и Worker остаются в двух зонах. Поддерживаем там запас мощности. |
| Отказала основная PostgreSQL | Amazon RDS Multi-AZ DB instance переключается на синхронный standby в другой зоне. API повторяет соединение по тому же DNS-имени. |
| Недоступен один брокер MSK | В топике `orders` три копии, `min.insync.replicas=2`, `acks=all`. Запись продолжается, пока доступны две синхронизированные копии. Worker читает `order.created` в группе `order-pickers`. |

Для офиса и склада запланировали две линии Direct Connect с разными точками подключения. Резерв — Site-to-Site VPN по независимым интернет-каналам с двумя туннелями на подключение. Со стороны VPC используем Virtual Private Gateway (VGW) для обоих вариантов. По BGP передаём один и тот же префикс офиса `10.20.0.0/16`. При равных префиксах VGW предпочитает Direct Connect, а в офисе задаём такой же приоритет. При потере обеих линий BGP переключает трафик на VPN. Распространение офисного маршрута включаем только в `rt-app-a`, `rt-app-b`, `rt-app-c`. Маршрут сам по себе доступа к приложениям не открывает. [Приоритет маршрутов Direct Connect и VPN](https://docs.aws.amazon.com/vpn/latest/s2svpn/vpn-route-priority.html)

## 6. Безопасность и журналирование

В таблице указали правила для новых соединений. Security Groups пропускают ответный трафик автоматически.

| Группа | Входящие | Исходящие |
| --- | --- | --- |
| `shop-alb` | TCP `80`, `443` от `0.0.0.0/0` | TCP `8443` к `shop-web` и `shop-api` |
| `shop-web` | TCP `8443` только от `shop-alb` | TCP `443` в интернет |
| `shop-api` | TCP `8443` только от `shop-alb` | TCP `5432` к `shop-db`, TCP `9098` к `shop-msk`, TCP `443` в интернет |
| `shop-worker` | — | TCP `9098` к `shop-msk`, TCP `443` в интернет |
| `shop-db` | TCP `5432` только от `shop-api` | — |
| `shop-msk` | TCP `9098` от `shop-api` и `shop-worker`, весь трафик от `shop-msk` | Весь трафик к `shop-msk` |

NAT Gateway не поддерживает Security Group. Исходящие подключения ограничивают группы приложений. При дополнительной фильтрации на уровне подсети учитываем, что для NACL нужны правила в обе стороны. [NAT Gateway и сетевые ограничения](https://docs.aws.amazon.com/vpc/latest/userguide/nat-gateway-basics.html)

На уровне VPC предусмотрели Flow Logs с фильтром `ALL` и доставкой в CloudWatch Logs. Действия `ACCEPT` и `REJECT`, адреса, порты и протокол помогают сверить фактические потоки с таблицей доступа. Например, `ACCEPT` от API к RDS на TCP `5432` соответствует схеме. `REJECT` на том же порту от витрины показывает, что её попытка подключения заблокирована. [Примеры записей Flow Logs](https://docs.aws.amazon.com/vpc/latest/userguide/flow-logs-records-examples.html)

## 7. Выводы

Сверили девять подсетей с зональными диапазонами и таблицами маршрутов. Проверили на примерах, что `/orders` ведёт в API, а `/account/orders` — на витрину. Разобрали, как зональные NAT ограничивают последствия отказа и почему маршрут между подсетями сам по себе не даёт доступ к PostgreSQL. Вынесли кэширование статики в отдельное правило CDN.

### Чек-лист самопроверки проекта

- [x] Обосновали CIDR и проверили отсутствие пересечений.
- [x] Разместили public-, private- и data-подсеть в каждой из трёх зон.
- [x] Задали маршруты до IGW и зональных NAT.
- [x] Обосновали ALB уровня L7 и сопоставили пути с целевыми группами.
- [x] Описали health checks обеих групп ALB.
- [x] Предусмотрели NAT Gateway в каждой зоне.
- [x] Разместили RDS в подсетях данных. Доступ на `5432` задан только от API.
- [x] Задали в проекте фильтр и назначение VPC Flow Logs.
- [x] Описали резервирование через Direct Connect и Site-to-Site VPN.
- [x] Приложили схему и таблицы маршрутов.

Пункт об удалении облачных ресурсов неприменим к проектной работе.

### Контрольные вопросы

1. **Чем VXLAN отличается от VLAN?** VLAN использует 12-битный идентификатор и даёт до 4094 сегментов в одном домене. VXLAN переносит кадры Ethernet поверх UDP/IP между узлами и использует 24-битный идентификатор, которого хватает примерно на 16 млн сегментов.
2. **Что выбрать для gRPC и WebSocket?** Если нужно разделять запросы по имени или пути, подойдёт ALB. Он поддерживает gRPC поверх HTTP/2 и переход на WebSocket. NLB подходит для передачи TCP без разбора HTTP.
3. **Зачем управлять TTL?** Без `Cache-Control` время хранения задаёт политика CDN. Долгий TTL может показать устаревшие цену или остатки. Персональные ответы в общем кэше могут попасть к другому пользователю.
4. **Сколько зональных NAT Gateway нужно на три зоны?** Три, по одному в каждой. При отказе NAT или целой зоны остальные сохраняют выход в интернет.
5. **Чем SG отличается от NACL?** SG действует на сетевой интерфейс и учитывает состояние соединения. NACL действует на подсеть и требует правил для прямого и ответного трафика.
6. **Зачем закрывать БД от интернета?** Так доступ к RDS ограничен API с нужной Security Group. Подключиться напрямую снаружи нельзя даже при наличии маршрута до других сервисов VPC.
7. **Что показывают VPC Flow Logs?** Метаданные соединения и результат фильтрации. По ним можно заметить неожиданные потоки и найти заблокированные подключения.
