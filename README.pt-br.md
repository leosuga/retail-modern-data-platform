# Retail Modern Data Platform & Analytics Engineering (PT-BR)

> **English Version:** [Read the English README (`README.md`)](README.md)

Plataforma ponta a ponta de **Engenharia de Analytics para Varejo Omnichannel**, desenhada para resolver três dores crônicas de diretoria e operação em redes varejistas:
1. **Divergência entre Comercial e Financeiro:** concilia *Receita Bruta Captada (PDV / E-commerce)* com *Receita Líquida Faturada (Financeiro)* isolando de forma rastreável cancelamentos, devoluções, descontos, frete e impostos.
2. **Distorção de Margem Histórica:** aplica **Slowly Changing Dimension Tipo 2 (SCD2)** sobre o custo de reposição (CMV), impedindo que reajustes de fornecedores alterem retroativamente a margem dos meses anteriores.
3. **Explosão de Custos em Cloud:** implementa **particionamento diário**, **clusterização (`store_id`, `product_id`)** e **carga incremental (`MERGE`)** no BigQuery ([Análise de FinOps](docs/finops_cost_analysis.md)).

---

## Visão Geral de Arquitetura & Linhagem (DAG)

![Retail Modern Data Platform Lineage DAG](docs/assets/lineage_dag.svg)

Especificação técnica completa, contratos de grão e governança LGPD: [Arquitetura do Sistema (`docs/architecture.md`)](docs/architecture.md).

---

## Resultados Verificados do Pipeline Local (`seed=42`, 180 Dias)

| Domínio | Métrica Auditada | Resultado Medido |
| :--- | :--- | :--- |
| **Star Schema Gold** | 3 Fatos + 5 Dimensões Conformadas | `8.063` itens vendidos · `12.600` snapshots de estoque · `540` entregas sell-in · `49` lojas/CDs · `12` fornecedores · `140` versões SCD2 · `1.368` clientes RFM · `180` datas |
| **Conciliação P&L** | Receita Captada → Receita Faturada | `R$ 3.008.741,70` → `R$ 2.048.995,60` (**Gap não explicado: `R$ 0,00`**) |
| **Integridade de Margem** | SCD2 Histórico vs. SCD1 Custo Atual | `R$ 456.460,78` vs. `R$ 354.829,03` (**`R$ 101.631,75` de distorção evitada**) |
| **Torre de Estoque** | Risco Atual & Capital Parado | `9` SKUs Curva A em ruptura (`R$ 117.019,62` em risco 7d) · `34` eventos de estoque fantasma · `R$ 1.576.133,69` excesso Curva C |
| **Supply Chain (Sell-In)** | OTIF & Fill Rate de Fornecedores | `R$ 12.619.830,06` recebidos · `R$ 650.767,93` cortes · `65,00%` OTIF · `96,59%` Fill Rate · `6,8d` lead time médio (`3` fornecedores <70% OTIF) |
| **Qualidade de Dados** | Asserções SQL Automatizadas | **`13 / 13 PASS`** |

---

## Destaques de Engenharia & Integração P0.2

- **Dataset Híbrido Reprodutível:** consome arquivos oficiais da **Olist** (se presentes em `data/raw_olist/`, licença `CC BY-NC-SA 4.0`) e complementa com um gerador determinístico (`seed=42`) simulando **45 lojas físicas**, **3 CDs**, **12 fornecedores industriais**, **pedidos de compra (*sell-in* com OTIF e Fill Rate)**, **histórico de CMV (SCD2)** e **snapshots diários de estoque**.
- **Transformação Dupla (`Dataform` + `dbt Core`):**
  - Modelos nativos GCP **Dataform (`.sqlx`)** com carga incremental `MERGE`, particionamento/clusterização e asserções inline ([`transform/dataform/`](transform/dataform/)).
  - Espelho portátil em **dbt Core** ([`transform/dbt/`](transform/dbt/)) para ambientes multicloud.
- **Exportação Gold Pronta para P0.2 (Power BI / Fabric):** `python -m src.cli export-gold` exporta as 8 tabelas Gold para `data/gold/*.csv` (+ `.parquet` se `pyarrow` estiver instalado) junto com `manifest.json`.
- **Plano FinOps BigQuery Sandbox:** `python -m src.cli bq-plan` exibe o DDL comparativo e as 3 queries de benchmark (*dry-run* de bytes escaneados).

---

## Como Executar Localmente

```bash
# 1. Pipeline completo (Bronze -> Silver/Gold -> exporta data/gold/ -> auditoria KPIs + 13 asserções)
python -m src.cli run-all

# 2. Exportar apenas a camada Gold para consumo no Power BI / Microsoft Fabric
python -m src.cli export-gold

# 3. Exibir plano de DDL e queries FinOps para BigQuery Sandbox (offline)
python -m src.cli bq-plan

# 4. Rodar testes automatizados e linter
pytest tests -q
ruff check src tests
```
