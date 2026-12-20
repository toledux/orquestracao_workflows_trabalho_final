# Pipeline Macroeconômico — World Bank API v2 com Prefect

Projeto final da disciplina de **Orquestração de Workflow**. Implementa um pipeline em camadas (**Bronze → Silver → Gold**, arquitetura Medalhão) totalmente dockerizado, consumindo dados públicos reais da **World Bank API v2** (sem API key), orquestrado com **Prefect 3** (`postgres` + `prefect-server` + `prefect-init` + `prefect-worker`) e persistido em **PostgreSQL 16**.

## 1. Problema, Negócio e Indicadores

Análises macroeconômicas comparativas entre países dependem de séries históricas consolidadas. O objetivo de negócio deste projeto é construir um **monitor comparativo da saúde econômica da América Latina** — substituindo a coleta manual por uma base histórica pronta para tomada de decisão em BI, dashboards ou notebooks.

### Escopo configurado (`.env`)

* **Países analisados (6):** Brasil (`BRA`), Argentina (`ARG`), Chile (`CHL`), Colômbia (`COL`), México (`MEX`) e Peru (`PER`).

* **Janela padrão:** `2016:2025`.

### Legenda dos indicadores consultados

| Código na API | Indicador | Unidade | Tipo | Regra de variação YoY (Gold) | 
| ----- | ----- | ----- | ----- | ----- | 
| `NY.GDP.MKTP.CD` | **PIB** (Produto Interno Bruto) | US\$ correntes | Volume | **Percentual (`yoy_change_pct`)** | 
| `SP.POP.TOTL` | **População total** | Habitantes | Volume | **Percentual (`yoy_change_pct`)** | 
| `NY.GDP.PCAP.CD` | **PIB per capita** | US\$ correntes | Volume | **Percentual (`yoy_change_pct`)** | 
| `FP.CPI.TOTL.ZG` | **Inflação** (IPC / variação anual) | % ao ano | Taxa | **Pontos percentuais (`yoy_change_pp`)** | 
| `SL.UEM.TOTL.ZS` | **Desemprego** (% da força de trabalho) | % | Taxa | **Pontos percentuais (`yoy_change_pp`)** | 

### Desafios técnicos resolvidos

* Falhas transitórias de rede, paginação incompleta e erros retornados com **HTTP 200** pela própria API.

* Valores ausentes (`null`) ou inválidos que distorcem médias e agregações.

* Duplicidade de dados ou perda de contexto ao reprocessar janelas parciais.

## 2. Arquitetura da Solução

Toda a lógica do pipeline fica concentrada em `pipeline_medalhao.py`, usando o modelo **Server + Init + Worker + `deploy.py`**:

| Artefato | Descrição | 
| ----- | ----- | 
| `Dockerfile.worker` | Imagem baseada em `prefecthq/prefect:3.2.15-python3.11` usada por `prefect-init` e `prefect-worker`. | 
| `docker-compose.yml` | Sobe `postgres`, `prefect-server`, `prefect-init` e `prefect-worker` com healthchecks, volumes e variáveis de ambiente. | 
| `deploy.py` | Registra no Prefect os 4 deployments no work pool `worldbank_work_pool`. | 
| `config.py` | Centraliza variáveis de ambiente (PostgreSQL, World Bank API e cron). | 
| `pipeline_medalhao.py` | Contém as 3 camadas (`bronze_flow`, `silver_flow`, `gold_flow`), o orquestrador (`worldbank_pipeline`) e o hook `on_failure`. | 
| `scripts/init_db.sql` | Cria o banco `prefect` e as tabelas do warehouse (`bronze_*`, `silver_*`, `gold_*`, `pipeline_audit_log`). | 
| `scripts/verify_idempotency.sh` | Comprova idempotência (2× janela cheia + janela parcial preservando YoY). | 

### Deployments criados automaticamente (`deploy.py`)

Não é necessário criar *Blocks* ou *Automations* manualmente na UI:

* **`worldbank-daily-deployment`** (`worldbank_pipeline`): agendado para rodar mensalmente no dia 15 às `06:00` (`America/Sao_Paulo`) quando `FLOW_CRON="0 6 15 * *"` está configurado, executando Bronze → Silver → Gold.

* **`worldbank-bronze-deployment`** (`bronze_flow`): ingestão bruta na Bronze.

* **`worldbank-silver-deployment`** (`silver_flow`): reprocessa a Silver lendo da Bronze no banco.

* **`worldbank-gold-deployment`** (`gold_flow`): reprocessa a Gold lendo da Silver no banco.

### O que fica disponível na camada Gold

* **`gold_macro_metrics`** *(1 linha por país, indicador e ano)*: ideal para acompanhar a trajetória individual de cada país, recuperação pós-pandemia (2020–2024) e sinais de estagflação.

* **`gold_regional_summary`** *(1 linha por região, indicador e ano)*: traz `countries_count`, média, mínimo, máximo e médias de YoY da região — funcionando como **benchmark** para comparar se um país está melhor ou pior que os vizinhos.

## 3. Ferramentas e Justificativa

* **Prefect 3 com Work Pool + Worker (em vez de Apache Airflow):** arquitetura enxuta com plano de controle (`prefect-server`), registro de deployments (`prefect-init` + `deploy.py`) e execução (`prefect-worker`), usando Python puro (`@flow`, `@task`).

* **World Bank API v2:** fonte oficial, pública e gratuita (sem chave de API).

* **PostgreSQL 16:** hospeda o banco interno do Prefect (`prefect`) e o warehouse analítico (`warehouse`), viabilizando `INSERT ... ON CONFLICT`.

* **Docker Compose:** garante execução reprodutível com um único comando.

## 4. Instruções de Execução (do zero)

```bash
docker compose up -d --build
```

Ao subir:

1. `wb_postgres` (`postgres:16-alpine`) cria os bancos `prefect` e `warehouse` via `scripts/init_db.sql` e expõe a porta `5433` no host mapeada para `5432` no container.

2. `wb_prefect_server` inicia a UI/API na porta `4200` após o healthcheck do PostgreSQL.

3. `wb_prefect_init` cria o work pool `worldbank_work_pool` (`|| true`), roda `deploy.py` e, quando `RUN_ON_START=true`, dispara `prefect deployment run "worldbank-macro-pipeline/worldbank-daily-deployment"` (`|| true`), encerrando com `restart: "no"`.

4. `wb_prefect_worker` aguarda o término com sucesso do `prefect-init` (`service_completed_successfully`) e passa a executar os deployments na fila.

* **UI do Prefect:** http://localhost:4200

* **PostgreSQL (host / DBeaver):** `localhost:5433` (mapeado para `5432` dentro da rede do Compose; banco `warehouse`, usuário `postgres`, senha `postgres`).

### Detalhes do `docker-compose.yml`

* **Ordem de inicialização e saúde:** `postgres` (`pg_isready`) → `prefect-server` (`/api/health`) → `prefect-init` (`service_completed_successfully`) → `prefect-worker`.

* **Variáveis de domínio no worker:** `WB_COUNTRIES`, `WB_INDICATORS`, `WB_DATE_RANGE`, `FLOW_CRON` e `FLOW_TIMEZONE` são repassadas ao `prefect-worker` (com fallback `0 6 * * *` no Compose caso não venham do `.env` — mantenha `FLOW_CRON="0 6 15 * *"` no `.env` para refletir a periodicidade mensal).

* **Persistência e desenvolvimento:** volume nomeado `postgres_data` para os dados do banco e bind mount `.:/app` em `prefect-init` e `prefect-worker`.

### Comandos úteis

```bash
# Ver logs do worker e da inicialização
docker compose logs -f prefect-worker
docker compose logs prefect-init

# Executar manualmente uma janela de anos
docker compose exec prefect-worker python /app/pipeline_medalhao.py --date-range 2015:2024

# Provar idempotência (2x janela cheia + 1x janela parcial preservando YoY)
bash scripts/verify_idempotency.sh 2015:2024

# Testar resiliência (simula falha para acionar retries, on_failure e auditoria FAILED)
docker compose exec prefect-worker python /app/pipeline_medalhao.py --date-range 2015:2024 --simulate-failure
```

## 5. Decisões Técnicas Relevantes

* **Simplicidade:** código concentrado em `config.py`, `pipeline_medalhao.py` e `deploy.py`, com nomes explícitos para facilitar leitura e manutenção.

* **Versão fixada no Docker:** `prefect==3.2.15` tanto no server quanto no worker.

* **Detecção de erro HTTP 200 e paginação:** a validação do payload transforma erros da World Bank API em exceções para acionar retries; a extração percorre todas as páginas automaticamente.

* **Camadas desacopladas no PostgreSQL:** a Silver lê da Bronze e a Gold lê **todo o histórico da Silver**. Assim, rodar apenas `--date-range 2025:2025` mantém o contexto de `2023` e **não** apaga o cálculo de YoY.

* **Idempotência:** todas as tabelas usam chave primária natural + `INSERT ... ON CONFLICT DO UPDATE`.

* **Resiliência e auditoria:** `retries=3` com backoff `[5, 10, 15]` segundos na Bronze, hook `on_failure` usando `flow_run_logger` e registro de `SUCCESS` e `FAILED` em `pipeline_audit_log`.

* **Fuso explícito:** cron `0 6 15 * *` em `America/Sao_Paulo` (06:00 BRT todos os dias 15 de cada mês), com atenção ao fallback do Compose caso `.env` não seja carregado.