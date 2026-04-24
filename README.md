# Cost Analysis Dashboard - Databricks

> Sistema de análise de custos e monitoramento de recursos no Databricks usando System Tables

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)

---

## Índice

- [Sobre o Projeto](#sobre-o-projeto)
- [Funcionalidades](#funcionalidades)
- [Estrutura do Projeto](#estrutura-do-projeto)
- [Pré-requisitos](#pré-requisitos)
- [Dashboard](#dashboard)
- [Queries Principais](#queries-principais)
- [Performance](#performance)

---

## Sobre o Projeto

O **Cost Analysis Dashboard** é uma solução de análise e monitoramento de custos no Databricks. Utilizando as **System Tables** nativas da plataforma, o projeto oferece visibilidade detalhada sobre gastos de computação através de dashboards interativos e queries SQL otimizadas.

Este repositório também contém exemplos práticos de:
- **Autoloader** para ingestão de dados streaming
- **PySpark** com exercícios e materiais de estudo
- **Spark Streaming** com Event Hubs
- **Spark Structured Streaming** com exemplos avançados

### Benefícios

- Visibilidade completa de gastos por recurso (Clusters, Warehouses, Jobs)
- Análise de tendências de uso ao longo do tempo
- Identificação de custos por usuário e equipe
- Métricas de performance de queries e recursos
- Detecção de anomalias e desperdícios
- Recomendações de otimização

---

## Funcionalidades

### Cost Analysis (System Tables)

#### Dashboard Interativo
- **General Compute:** Visão geral de custos por produto
- **Clusters:** Análise detalhada de clusters interativos
- **Warehouses:** Performance e custos de SQL Warehouses
- **Jobs:** Análise de custos por jobs agendados

#### Queries Otimizadas
- Cálculo de custos com join entre `billing.usage` e `list_prices`
- Agregações por produto, cluster, warehouse e owner
- Análise temporal de tendências
- Detecção de anomalias de custo

### Exemplos de Streaming e PySpark

#### Autoloader
- Ingestão incremental de dados
- Exemplos com CSV e JSON
- Configurações de schema inference e evolution

#### PySpark Mastering
- Exercícios práticos de transformações
- Estudo de DataFrames e SQL
- Dados de exemplo (sales_data.csv)

#### Spark Streaming
- Integração com Azure Event Hubs
- Structured Streaming com checkpointing
- Queries de monitoramento

---

## Estrutura do Projeto

```
databricks-workspace/
│
├── Autoloader/
│   └── Autoloader/
│       ├── GenerateStreamingData-Autoloader.ipynb    # Geração de dados streaming
│       └── Mastering Autoloader.ipynb                # Exemplos de Autoloader
│
├── MasteringPyspark/
│   ├── Study PySpark/
│   │   ├── product_data.json                         # Dados de exemplo
│   │   ├── sales_data.csv                            # Dados de vendas
│   │   ├── sales_data_corrupted.csv                  # Dados com erros
│   │   ├── Learning PySpark - Demo.ipynb             # Tutorial PySpark
│   │   └── Learning PySpark-Exercises.ipynb          # Exercícios práticos
│
├── Spark Streaming Event Hubs/
│   ├── Spark Structured Streaming/
│   │   ├── GenerateStreamingData.ipynb               # Geração de dados
│   │   └── Spark Streaming from Event hubs.ipynb    # Consumo Event Hubs
│
├── SparkStructuredStreaming/
│   └── Mastering Spark Structured Streaming/
│       ├── GenerateStreamingData.ipynb               # Geração de dados
│       ├── Mastering Spark Streaming.ipynb           # Exemplos avançados
│       └── StreamingMonitoringQuery.sql              # Monitoramento
│
└── System Tables/
    ├── System tables.ipynb                           # Introdução System Tables
    ├── Collect_metadata.ipynb                        # Coleta de metadados
    └── Cost Analysis.lvdash.json                     # Dashboard de custos
```

---

## Pré-requisitos

### Databricks
- Workspace Databricks (AWS, Azure ou GCP)
- DBR 13.3 ou superior (recomendado)
- Unity Catalog habilitado (para System Tables)

### Permissões Necessárias

```sql
-- Permissões para System Tables
GRANT SELECT ON system.billing.usage TO `your_user`;
GRANT SELECT ON system.billing.list_prices TO `your_user`;
GRANT SELECT ON system.compute.clusters TO `your_user`;
GRANT SELECT ON system.compute.warehouses TO `your_user`;
GRANT SELECT ON system.query.history TO `your_user`;
GRANT SELECT ON system.access.audit TO `your_user`;
```

### Recursos Computacionais
- **Para Cost Analysis:** SQL Warehouse (Medium ou Large)
- **Para Streaming:** Cluster com 2+ workers
- **Para PySpark:** Cluster single-node ou 2 workers

---

### Exemplos de Streaming

#### Autoloader

```python
# Abra: Autoloader/Autoloader/Mastering Autoloader.ipynb

# Exemplo básico de Autoloader
df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", "/path/to/schema")
    .load("/path/to/data")
)

df.writeStream \
    .format("delta") \
    .option("checkpointLocation", "/path/to/checkpoint") \
    .start("/path/to/output")
```

#### Spark Structured Streaming

```python
# Abra: SparkStructuredStreaming/Mastering Spark Structured Streaming/
# Mastering Spark Streaming.ipynb

# Exemplo de streaming com aggregação
streamDF = spark.readStream \
    .format("delta") \
    .load("/path/to/streaming/data")

aggregatedDF = streamDF \
    .groupBy("category") \
    .count()

query = aggregatedDF.writeStream \
    .format("memory") \
    .queryName("streaming_counts") \
    .outputMode("complete") \
    .start()
```

### Estudos de PySpark

```python
# Abra: MasteringPyspark/Study PySpark/Learning PySpark - Demo.ipynb

# Carregar dados de exemplo
sales_df = spark.read.csv(
    "MasteringPyspark/Study PySpark/sales_data.csv",
    header=True,
    inferSchema=True
)

# Análise básica
sales_df.groupBy("product") \
    .agg({"amount": "sum"}) \
    .show()
```

---

## Dashboard

### Abas do Cost Analysis Dashboard

| Aba | Descrição | Principais Métricas |
|-----|-----------|---------------------|
| **Data** | Dados brutos de billing | Registros completos de uso |
| **General Compute** | Visão geral de custos | Custo total, distribuição por produto, tendências |
| **Clusters** | Análise de clusters | Top clusters por custo, análise por owner |
| **Warehouses** | Análise de warehouses | Performance, custo por query, taxa de falhas |
| **Jobs** | Análise de jobs | Custos por job, frequência de execução |

### Queries Base do Dashboard

#### Query: General Compute (All)
```sql
SELECT
    usage_metadata,
    U.sku_name,
    ROUND(usage_quantity, 2) as usage_quantity,
    ROUND(U.usage_quantity * P.pricing.effective_list.default, 2) as usage_cost,
    usage_start_time,
    usage_end_time,
    U.workspace_id,
    billing_origin_product 
FROM system.billing.usage U
JOIN system.billing.list_prices P ON P.sku_name = U.sku_name
WHERE U.usage_end_time >= P.price_start_time
    AND (P.price_end_time IS NULL OR U.usage_end_time < P.price_end_time)
```

#### Query: Clusters Analysis
```sql
WITH UsageMetadata AS (
    SELECT
        usage_metadata.cluster_id,
        usage_metadata,
        U.sku_name,
        ROUND(usage_quantity, 2) as usage_quantity,
        ROUND(U.usage_quantity * P.pricing.effective_list.default, 2) AS usage_cost,
        usage_start_time,
        usage_end_time 
    FROM system.billing.usage U
    JOIN system.billing.list_prices P ON P.sku_name = U.sku_name
    WHERE U.usage_end_time >= P.price_start_time
        AND (P.price_end_time IS NULL OR U.usage_end_time < P.price_end_time)
),
Clusters AS (
    SELECT 
        cluster_id,
        cluster_name,
        worker_count,
        owned_by
    FROM system.compute.clusters
    QUALIFY ROW_NUMBER() OVER(PARTITION BY cluster_id ORDER BY change_time DESC) = 1
),
Commands AS (
    SELECT 
        request_params.commandText as commandText,
        CAST(request_params.executionTime as float) as executionTime,
        request_params.clusterId as cluster_id,
        event_date
    FROM system.access.audit 
    WHERE action_name = 'runCommand'
)    
SELECT 
    U.*,
    C.cluster_name,
    C.worker_count,
    C.owned_by,
    Q.commandText,
    Q.executionTime,
    Q.event_date 
FROM UsageMetadata U
LEFT JOIN Clusters C ON U.cluster_id = C.cluster_id
LEFT JOIN Commands Q ON Q.cluster_id = C.cluster_id
```

#### Query: Warehouses Analysis
```sql
WITH UsageMetadata AS (
    SELECT
        usage_metadata.warehouse_id,
        usage_metadata,
        U.sku_name,
        ROUND(usage_quantity, 2) as usage_quantity,
        ROUND(U.usage_quantity * P.pricing.effective_list.default, 2) AS usage_cost,
        usage_start_time,
        usage_end_time 
    FROM system.billing.usage U
    JOIN system.billing.list_prices P ON P.sku_name = U.sku_name
    WHERE U.usage_end_time >= P.price_start_time
        AND (P.price_end_time IS NULL OR U.usage_end_time < P.price_end_time)
),
Warehouses AS (
    SELECT 
        warehouse_id,
        warehouse_name,
        warehouse_type,
        warehouse_size 
    FROM system.compute.warehouses
),
Queries AS (
    SELECT 
        compute.warehouse_id,
        total_duration_ms/1000 as total_duration_sec,
        start_time,
        statement_text,
        execution_status,
        client_application
    FROM system.query.history
)
SELECT 
    U.*,
    W.warehouse_name,
    W.warehouse_size,
    W.warehouse_type,
    Q.total_duration_sec,
    Q.start_time,
    Q.statement_text,
    Q.execution_status,
    Q.client_application
FROM UsageMetadata U
INNER JOIN Warehouses W ON U.warehouse_id = W.warehouse_id
LEFT JOIN Queries Q ON Q.warehouse_id = W.warehouse_id
```

---

## Queries Principais

### Análise de Custos

```sql
-- Custo total por produto (últimos 30 dias)
SELECT 
    billing_origin_product,
    COUNT(*) as record_count,
    ROUND(SUM(usage_quantity), 2) as total_usage,
    ROUND(SUM(U.usage_quantity * P.pricing.effective_list.default), 2) as total_cost
FROM system.billing.usage U
JOIN system.billing.list_prices P ON P.sku_name = U.sku_name
WHERE U.usage_end_time >= P.price_start_time
    AND (P.price_end_time IS NULL OR U.usage_end_time < P.price_end_time)
    AND DATE(usage_start_time) >= CURRENT_DATE() - INTERVAL '30' DAY
GROUP BY billing_origin_product
ORDER BY total_cost DESC;
```

```sql
-- Top 10 clusters por custo
SELECT 
    C.cluster_name,
    C.owned_by,
    C.worker_count,
    ROUND(SUM(U.usage_quantity * P.pricing.effective_list.default), 2) as total_cost
FROM system.billing.usage U
JOIN system.billing.list_prices P ON P.sku_name = U.sku_name
LEFT JOIN system.compute.clusters C ON U.usage_metadata.cluster_id = C.cluster_id
WHERE U.usage_end_time >= P.price_start_time
    AND (P.price_end_time IS NULL OR U.usage_end_time < P.price_end_time)
    AND U.usage_metadata.cluster_id IS NOT NULL
    AND DATE(usage_start_time) >= CURRENT_DATE() - INTERVAL '30' DAY
GROUP BY C.cluster_name, C.owned_by, C.worker_count
QUALIFY ROW_NUMBER() OVER(PARTITION BY C.cluster_id ORDER BY C.change_time DESC) = 1
ORDER BY total_cost DESC
LIMIT 10;
```

### Análise de Performance

```sql
-- Performance de warehouses
SELECT 
    W.warehouse_name,
    W.warehouse_size,
    COUNT(Q.query_id) as total_queries,
    ROUND(AVG(Q.total_duration_ms/1000), 2) as avg_duration_sec,
    SUM(CASE WHEN Q.execution_status = 'FAILED' THEN 1 ELSE 0 END) as failed_queries
FROM system.compute.warehouses W
LEFT JOIN system.query.history Q ON W.warehouse_id = Q.compute.warehouse_id
WHERE Q.start_time >= CURRENT_DATE() - INTERVAL '7' DAY
GROUP BY W.warehouse_name, W.warehouse_size
ORDER BY total_queries DESC;
```

---

## Performance

### Otimizações Aplicadas

1. **Filtros Temporais**
   - Limitação de período para reduzir volume de dados
   - Uso de `DATE(usage_start_time) >= CURRENT_DATE() - INTERVAL 'X' DAY`

2. **Agregações Eficientes**
   - Uso de SUM, AVG, COUNT para reduzir linhas retornadas
   - GROUP BY apropriado por dimensões relevantes

3. **JOINs Otimizados**
   - INNER JOIN quando possível
   - LEFT JOIN apenas quando necessário
   - Uso de QUALIFY para filtrar versões mais recentes

4. **CTEs (Common Table Expressions)**
   - Melhor legibilidade e manutenção
   - Reuso de subqueries
   - Facilita otimização pelo Spark SQL engine

### Tempo de Execução Esperado

| Query | Volume de Dados | Tempo Médio |
|-------|----------------|-------------|
| Custo Total (30 dias) | ~100K registros | 3-5 segundos |
| Top Clusters | ~50K registros | 5-8 segundos |
| Warehouse Performance | ~200K registros | 8-12 segundos |
| Dashboard Completo | ~500K registros | 30-45 segundos |

**Nota:** Tempos variam baseado no tamanho do warehouse e volume de dados.

### Dicas de Performance

1. Use SQL Warehouses ao invés de Clusters para queries analíticas
2. Limite o período de análise (comece com 7 ou 30 dias)
3. Use filtros específicos (workspace, produto, owner)
4. Execute em horários de baixo uso para melhor performance

---

## Expansão Futura

Embora o projeto atual utilize queries diretas sobre System Tables, ele pode ser expandido para uma arquitetura Medallion (Bronze/Silver/Gold) para cenários que exijam:

- Melhor performance para grandes volumes de dados
- Histórico de dados além da retenção das System Tables
- Agregações pré-calculadas para dashboards complexos
- Refresh incremental e agendado
- Queries com tempo de resposta < 2 segundos

Para implementar a arquitetura Medallion:
1. **Bronze:** Cópia incremental das System Tables
2. **Silver:** Transformações e cálculos de custos
3. **Gold:** Agregações otimizadas para dashboard

---

## Suporte

- Email: henriquegmour4@gmail.com

---

<div align="center">

[Voltar ao topo](#cost-analysis-dashboard---databricks)

</div>
