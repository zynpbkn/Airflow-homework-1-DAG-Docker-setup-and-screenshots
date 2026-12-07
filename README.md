# Airflow-homework-1-DAG-Docker-setup-and-screenshots
# Airflow Ödevi 1 — CSV → PostgreSQL, Saatlik Yenilenen View

Apache Airflow 3.4.0 ile `retail_db` CSV dosyalarını PostgreSQL'e yükleyen ve iş birimlerinin sipariş durumunu ürün bazında sorgulayabileceği `serving.v_product_status_track` view'ını **her saat** yenileyen bir DAG.

> *"XX numaralı siparişteki YY ürünü teslim edildi mi? Ödemesi yapıldı mı? İptal edildi mi?"*

## Mimari

| Şema | Nesne | Türü | Kaynak |
|:---|:---|:---|:---|
| `staging` | `orders` | Tablo | `orders.csv` |
| `staging` | `order_items` | Tablo | `order_items.csv` |
| `staging` | `products` | Tablo | `products.csv` |
| `serving` | `v_product_status_track` | View | Üç staging tablosunun birleşimi |

Kaynak veri: [`erkansirin78/datasets/retail_db`](https://github.com/erkansirin78/datasets/tree/master/retail_db)

## Proje yapısı

```text
.
├── dags/
│   └── airflow_hw1_dag.py
├── images/
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
└── README.md
```

## Kurulum

```bash
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env
echo -e "DOCKER_GID=$(getent group docker | cut -d: -f3)" >> .env

docker compose run airflow-cli airflow config list
docker compose up airflow-init
docker compose up -d --build
```

![docker compose up](images/01_docker_compose_up.png)

Arayüz: http://localhost:8080 (`airflow` / `airflow`)

## 1. PostgreSQL hazırlığı

`postgres` servisi Airflow'un metadata veritabanıdır ve ana makineye port açmaz, bu yüzden `psql` container içinden çalıştırılır:

```bash
docker compose exec postgres psql -U airflow -d airflow
```

```sql
CREATE DATABASE traindb;
CREATE USER train WITH PASSWORD 'Ankara06';
GRANT ALL PRIVILEGES ON DATABASE traindb TO train;
\c traindb
GRANT ALL ON SCHEMA public TO train;
```

![psql komutları](images/02_psql_create_db.png)

## 2. Airflow bağlantısı: `postgresql_conn`

Admin → Connections:

| Alan | Değer |
|:---|:---|
| Connection ID | `postgresql_conn` |
| Connection Type | Postgres |
| Host | `postgres` (docker-compose servis adı) |
| Login / Password | `train` / `Ankara06` |
| Port | `5432` |
| Database | `traindb` |

![postgresql_conn](images/03_connection_form.png)
![Grid görünümü](images/04_dag_grid.png)

## 3. DAG

Kaynak kod: [`dags/airflow_hw1_dag.py`](dags/airflow_hw1_dag.py)

Task zinciri: `create_staging_schema → load_orders → load_order_items → load_products → create_serving_schema → create_view_product_status_track`

- `schedule="@hourly"`, `catchup=False`
- CSV başlıkları camelCase olduğu için (`orderItemSubTotal` gibi) kolon adları `snake_case`'e çevrilerek yüklenir.
- `order_items.csv` içindeki `orderItemName` kolonu aslında sipariş kalemi ID'sidir; view'da `order_item_id` olarak adlandırılmıştır.
- Staging tabloları `DROP` edilmez, `TRUNCATE` edilip yeniden doldurulur. View bu tablolara bağlı olduğu için `DROP` yapılsaydı saatlik ikinci çalışmada `cannot drop table ... other objects depend on it` hatası alınırdı.

### Çalıştırma sonucu

![Grid görünümü](images/04_dag_grid2.png)
![Grid görünümü](images/04_dag_grid3.png)

![Graph görünümü](images/05_dag_graph.png)

## 4. Doğrulama

```bash
docker compose exec postgres psql -U train -d traindb
```

```sql
SELECT COUNT(*) FROM serving.v_product_status_track;
```

![COUNT](images/06_count.png)

```sql
SELECT * FROM serving.v_product_status_track LIMIT 5;
```

![İlk 5 satır](images/07_select_limit5.png)

View `172198` satır döndürür. Bu sayı `order_items.csv` içindeki kalem sayısıyla aynıdır; yani her sipariş kalemi hem sipariş hem ürün ile eşleşmiştir.

## Kontrol listesi

- [x] `traindb` veritabanı, `train` kullanıcısı ve yetkiler mevcut
- [x] `postgresql_conn` Airflow bağlantısı çalışıyor
- [x] DAG'de 6 task var, zincir `t1 → t2 → t3 → t4 → t5 → t6`
- [x] Üç CSV `staging` altına aynı isimli tablolar olarak yüklendi
- [x] `serving.v_product_status_track` mevcut ve birleştirilmiş satırlar döndürüyor
- [x] `schedule="@hourly"` ve `catchup=False`
- [x] DAG uçtan uca başarıyla çalıştı
