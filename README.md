# Практическая работа 5

По коду есть комментарии с описанием тех или иных методов. По структуре (основное):
- `Main` - запуск
- `Handler` - основная логика (создание и вызов 2 консьюмеров `MessageConsumer` для разных топиков)
- `MessageConsumer` - консьюмер с вычиткой по 1 сообщению

### При запуске локально
- Необходимо запустить `docker-compose.yaml` (<u>**предварительно закомментировать блок с контейнером приложения**</u>)
- Запустить `Main`

### При запуске через docker-compose
- Необходимо запустить `docker-compose.yaml`

### Компоненты и структура
|-- `infrastructure`  
&nbsp; &nbsp; |-- `confluent-hub-components` - содержит `debezium-connector-postgres` для использования  
&nbsp; &nbsp; |-- `grafana` - настройки для образа `grafana` (конфиг grafana, конфиг дашборда итд)  
&nbsp; &nbsp; |-- `kafka-connect` - настройки для `kafka-connect` (jmx агент для `prometheus`, скрипт для создания коннектора с `postgres` итд)  
&nbsp; &nbsp; |-- `postgres` - содержит конфиг для образа + скрипт для инициализации таблиц и первоначального наполнения данными  
&nbsp; &nbsp; |-- `prometheus` - содержит конфиг для образа  
|-- `src` - описан выше (приложение для создания двух консьюмеров для вычитки сообщений из топиков)  
|-- `docker-compose.yaml` - сборка всех образов  
|-- `Dockerfile` - инструкции для сборки образа из src

### Настройка для pg-connector
Пример из файла:
```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector", 
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "postgres-user",
  "database.password": "postgres-pw",
  "database.dbname": "shop",
  "database.server.name": "shop",
  "table.include.list": "public.users,public.orders",
  "topic.prefix": "pg.shop",
  "topic.creation.enable": "true",
  "topic.creation.default.replication.factor": "-1",
  "topic.creation.default.partitions": "-1",
  "skipped.operations": "none",
  "snapshot.mode": "initial"
}
```
Описание:
- `connector.class` - класс коннектора
- `database.hostname` - хост БД
- `database.port` - порт БД
- `database.user` - username для авторизации в БД
- `database.password` - пароль для авторизации в БД
- `database.dbname` - название БД
- `database.server.name` - логическое имя источника для Debezium
- `table.include.list` - список таблиц которые будут вычитываться
- `topic.prefix` - префикс топиков
- `topic.creation.enable` - создание топиков, если их нет
- `topic.creation.default.replication.factor` - дефолтное значение replication.factor при создании
- `topic.creation.default.partitions` - дефолтное значение partitions при создании
- `skipped.operations` - какие операции игнорим (фиксируем всё)
- `snapshot.mode` - вычитка всех данных при старте

### Прогон для мониторинга в `grafana`
- выполнить скрипт (./infrastructure/postgres/script/test-data.sql) из консоли контейнера `postgres` 
```sql
WITH generated_users AS (
INSERT INTO users (name, email)
SELECT
    'User_' || i || '_' || substring('abcdefghijklmnopqrstuvwxyz', (random()*26)::int + 1, 1),
    'user_' || i || '@example.com'
FROM generate_series(1, 9000000) AS i
    RETURNING id
)
INSERT INTO orders (user_id, product_name, quantity)
SELECT u.id,
       'Product_' || (1 + (random() * 10)::int),
       1 + (random() * 5)::int
FROM generated_users u;
```