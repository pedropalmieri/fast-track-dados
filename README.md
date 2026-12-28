# Produção científica brasileira com Python, PySpark e Databricks (Arquitetura Medalhão)

Este repositório reúne a minha entrega final do **Fast Track 3 - Engenharia de Dados (Tiller Petrobras / Compass UOL)**. Comecei este projeto lá atrás testando o cruzamento entre OpenAlex e IBGE localmente com DuckDB (mantive o registro em [GUIA_PASSO_A_PASSO.md](GUIA_PASSO_A_PASSO.md) e [APRENDIZADOS.md](APRENDIZADOS.md)), depois passei a transformar os dados no Databricks SQL e agora levei o pipeline inteiro para o **Databricks Free Edition (Serverless)**, aplicando Arquitetura Medalhão (Landing/Raw, Bronze, Silver e Gold), Delta Lake, Unity Catalog, Workflows e AI/BI Dashboard.

**Autor: Pedro Palmieri.**

---

## Entrega Final: Pipeline Medalhão no Databricks

Organizei a documentação da entrega final em três arquivos principais para facilitar a leitura e a conferência:

- **Apresentação passo a passo (como ficou, como rodar e como validar cada parte):** [APRESENTACAO_MEDALHAO.md](APRESENTACAO_MEDALHAO.md)
- **Documentação de arquitetura (diagramas, modelo Star Schema e dicionário das camadas):** [docs/arquitetura/MEDALHAO_DATABRICKS.md](docs/arquitetura/MEDALHAO_DATABRICKS.md)
- **Evidências das execuções no Databricks (Workflow, `MERGE`, Time Travel, logs e dashboard):** [databricks/evidencias/README.md](databricks/evidencias/README.md)

### O que eu quis responder e quais APIs usei

O objetivo do projeto é analisar a produção científica ligada a instituições brasileiras respondendo a seis perguntas:

1. Como evoluiu o total nacional de trabalhos por ano em comparação com o recorte coletado?
2. Quais instituições brasileiras mais aparecem no ranking anual e acumulado?
3. Como os trabalhos se distribuem por região, estado (UF) e município oficial?
4. Quais são os principais temas e grandes áreas de pesquisa?
5. Qual é a proporção de trabalhos feitos por uma só instituição frente às colaborações entre instituições e entre estados?
6. O que ajuda a explicar por que algumas regiões e universidades concentram mais publicações (`gold_regional_drivers`)?

Para montar essa base, juntei duas APIs públicas acessadas via HTTPS (porta 443): **OpenAlex** (`/works`, `/works/{id}` e `/institutions`, que trazem listas aninhadas de autores/instituições, paginação por cursor e o total nacional em `meta.count`) e **IBGE Localidades** (`/municipios` e `/regioes`, que fornecem a hierarquia oficial de município, estado e região).

### Arquitetura Medalhão no Unity Catalog (`workspace`)

```mermaid
flowchart LR
    APIs["OpenAlex + IBGE\n(HTTPS / 443)"] --> RAW["Landing / Raw\nVolume: workspace.ft_raw.landing\n/{entidade}/year=YYYY/month=MM/day=DD/"]
    RAW -->|"PySpark"| BRONZE["Bronze (Delta)\nworkspace.ft_bronze.*\n(+ colunas de auditoria)"]
    BRONZE -->|"PySpark + MERGE INTO"| SILVER["Silver (Delta)\nworkspace.ft_silver.*\n(limpeza, explode, IBGE, validações)"]
    SILVER -->|"If/Else + Spark SQL"| GOLD["Gold (Delta + UC Comments)\nworkspace.ft_gold.*\n(Star Schema + 6 Data Marts + Logs)"]
    GOLD --> DASH["AI/BI Dashboard\n+ Delta Time Travel / OPTIMIZE / VACUUM"]
```

### Modelo de dados da camada Gold (Star Schema, Data Marts e Logs)

```mermaid
erDiagram
    dim_tempo ||--o{ fct_producao_cientifica : "year_key"
    dim_instituicao ||--o{ fct_producao_cientifica : "institution_key"
    dim_geografia ||--o{ fct_producao_cientifica : "geo_key"
    dim_tema ||--o{ fct_producao_cientifica : "topic_key"
```

- **Dimensões:** `dim_tempo` (ano e `source_available_works`), `dim_instituicao` (instituições brasileiras já cruzadas com o IBGE), `dim_geografia` (município, UF e região IBGE) e `dim_tema` (tema principal e grande área).
- **Tabela fato:** `fct_producao_cientifica` no grão `(work_id, institution_key)`, com citações, acesso aberto, flags de colaboração e `work_fractional_weight` (`1 / instituições no trabalho`) para permitir somas sem contar o mesmo artigo duas vezes.
- **Data Marts e logs:** `gold_annual_production`, `gold_institution_ranking`, `gold_geographic_distribution`, `gold_topic_trends`, `gold_collaboration_network`, `gold_regional_drivers`, `gold_pipeline_execution_log` e `gold_pipeline_step_log`. Todas as **13 tabelas Gold** e **53 colunas** principais receberam `COMMENT` no Unity Catalog.

### Atualização automatizada, checagens de erro e logs

Configurei a rotina de atualização no Workflow [`pipeline_medalhao_job.json`](databricks/workflows/pipeline_medalhao_job.json) e na camada Silver ([`03_bronze_para_silver.py`](databricks/notebooks/03_silver/03_bronze_para_silver.py)):

1. **Agendamento diário (pausado para demonstração):** deixei um cron diário às `06:00 (America/Sao_Paulo)` salvo com `pause_status: PAUSED` para evitar cobranças ou execuções indesejadas enquanto demonstro o projeto. Para ativar, basta habilitar nos gatilhos do Job no Databricks.
2. **Busca de novidades sem perder o histórico:** na Silver, os `MERGE INTO` comparam os campos de negócio usando `IS DISTINCT FROM` para saber exatamente quantas linhas são novas ou mudaram. Os registros anteriores continuam preservados.
3. **Condição `If/Else` (`verificar_novos_dados`):**
   - Quando há registros novos ou alterados (ou quando eu passo `force_gold = true`), o Workflow segue para `silver_para_gold` e `governanca_delta`, atualiza a Gold e grava `status = UPDATED`.
   - Quando não há novidades, o Workflow pula `silver_para_gold` e `governanca_delta` (`SKIPPED / EXCLUDED`), mantém a Gold intacta, termina o Job como `SUCCESS` e grava `status = NO_CHANGES`.
4. **Logs e proteções contra falhas em todo o fluxo:**
   - **No Unity Catalog:** `workspace.ft_gold.gold_pipeline_execution_log` guarda o resumo de cada execução (`executed_at_utc`, `latest_publication_date`, `status`, contagens e mensagem) e `workspace.ft_gold.gold_pipeline_step_log` registra passo a passo cada camada (`stage`, `step_name`, `status`, `records_in`, `records_out`, `records_rejected`, `duration_ms`, `error_type` e mensagem sem vazar chaves).
   - **Proteções contra falhas de API e dados inválidos (`src/pipeline_logging.py`):** confiro o formato JSON retornado pelo OpenAlex (`/works`, `/institutions`) e pelo IBGE (exigindo ao menos 5.500 municípios e a hierarquia de UF/região), releio os arquivos gravados na Landing para checar integridade, faço retentativas com log no `HttpClient` (`429`, `5xx` e timeout) e no Workflow (`max_retries: 2`, `timeout_seconds: 600`), bloqueio a Silver se mais de 20% dos trabalhos forem descartados e aviso/bloqueio se o cruzamento com o IBGE cair abaixo do esperado (> 10% aviso, > 50% bloqueio).
   - **No AI/BI Dashboard:** o topo mostra a última execução da pipeline (horário de Brasília), a data mais recente encontrada nos dados e o status, e o rodapé traz a tabela com o histórico de execuções.
   - **No repositório:** exportei os logs para [databricks/evidencias/logs_execucao_pipeline.json](databricks/evidencias/logs_execucao_pipeline.json) e [databricks/evidencias/logs_etapas_pipeline.json](databricks/evidencias/logs_etapas_pipeline.json).

### Estrutura dos arquivos da entrega Medalhão

| Etapa | Arquivo | O que faz |
|---|---|---|
| **00 - Setup UC** | [00_criar_estrutura_uc.sql](databricks/notebooks/00_setup/00_criar_estrutura_uc.sql) | Cria os esquemas `ft_raw`, `ft_bronze`, `ft_silver`, `ft_gold` e o Volume `landing` |
| **01 - Ingestão** | [01_ingestao_apis_landing.py](databricks/notebooks/01_ingestao/01_ingestao_apis_landing.py) | Testa HTTPS (porta 443), consulta OpenAlex e IBGE com paginação/retry e grava JSONs por entidade e `year/month/day` |
| **02 - Bronze** | [02_landing_para_bronze.py](databricks/notebooks/02_bronze/02_landing_para_bronze.py) | Lê os JSONs em PySpark sem alterar o conteúdo bruto, grava em Delta e adiciona `_ingested_at`, `_source_file`, `_extract_date` e `_run_id` |
| **03 - Silver** | [03_bronze_para_silver.py](databricks/notebooks/03_silver/03_bronze_para_silver.py) | Limpa, tipa, faz `explode`, cruza com o IBGE, aplica regras de qualidade, roda `MERGE INTO` com `IS DISTINCT FROM` e grava os logs |
| **04 - Gold** | [04_silver_para_gold.sql](databricks/notebooks/04_gold/04_silver_para_gold.sql) | Monta o Star Schema (`dim_tempo`, `dim_geografia`, `dim_instituicao`, `dim_tema`, `fct_producao_cientifica`), os 6 Data Marts e os `COMMENT` no Unity Catalog |
| **05 - Governança** | [05_delta_timetravel_otimizacao.sql](databricks/notebooks/05_governanca/05_delta_timetravel_otimizacao.sql) | Roda `DESCRIBE HISTORY`, consultas de Time Travel (`VERSION AS OF`), `OPTIMIZE + ZORDER`, `VACUUM RETAIN 168 HOURS` e conferência no `information_schema` |
| **Módulos em `src/`** | [src/medalhao_ingest.py](src/medalhao_ingest.py), [src/databricks_utils.py](src/databricks_utils.py), [src/pipeline_logging.py](src/pipeline_logging.py), [src/http_client.py](src/http_client.py) | Código compartilhado entre os notebooks para ingestão, logs, validações de contrato/qualidade, leitura de widgets/`taskValues` e chave opcional via Databricks Secrets |
| **Workflow** | [pipeline_medalhao_job.json](databricks/workflows/pipeline_medalhao_job.json) | Job multi-tarefa (7 etapas com `If/Else`, retentativas, timeout, parâmetros e cron diário pausado) |
| **Dashboard** | [producao_cientifica_br.lvdash.json](databricks/dashboard/producao_cientifica_br.lvdash.json) | AI/BI Dashboard publicado sobre `workspace.ft_gold` com indicadores de atualização, temas, análise regional e tabela de logs |

### Como rodar e conferir

```bash
# 1. Rodar os 37 testes unitários locais (offline, sem precisar de credenciais)
.venv/bin/python -m unittest discover -s tests -v

# 2. Entrar no Databricks via OAuth pelo navegador (sem deixar token fixo no código)
databricks auth login --host https://SEU-WORKSPACE --profile fast-track

# 3. Subir módulos, notebooks, Workflow e AI/BI Dashboard, e rodar o pipeline no Serverless
.venv/bin/python databricks/scripts/deploy_databricks.py --profile fast-track --dashboard --run

# 4. Conferir ao vivo todas as camadas e os 10 datasets do Dashboard (23 verificações)
.venv/bin/python databricks/scripts/validar_todas_camadas.py --profile fast-track

# 5. Exportar evidências de contagens, Time Travel e logs de execução/etapas
.venv/bin/python databricks/scripts/coletar_evidencias.py --profile fast-track
```

### Resumo do que já foi validado (`2026-12-24`)
- **4 execuções do Workflow com sucesso (`job_id=593704773841371`):** `239122077021383` (4m42s, carga inicial), `229986421438577` (3m49s, teste de idempotência), `176771330083717` (2m49s, `If/Else` identificando `NO_CHANGES`) e `32764992518544` (3m19s, validação completa das checagens de erro e do `gold_pipeline_step_log`).
- **Idempotência testada na prática:** depois das 4 execuções, `ft_bronze.works` somou **1.200** linhas (`append`), enquanto `ft_silver.works` manteve **300** linhas e `ft_silver.work_affiliations` manteve **562** vínculos únicos (100% encontrados no IBGE).
- **Delta Lake e Unity Catalog:** versões `0` (`CREATE`), `1`, `4`, `7` e `8` (`MERGE`) consultáveis via `VERSION AS OF`, manutenção com `OPTIMIZE` e `VACUUM RETAIN 168 HOURS`, e **13/13 tabelas Gold** + **53 colunas** com `COMMENT` no catálogo.
- **AI/BI Dashboard publicado:** `Producao Cientifica Brasileira - Gold (Medalhao)` (`dashboard_id=01f1ff9cc9591c72bf0cbd2c46fb9df6`) com **10/10 datasets** validados ao vivo (**23/23 checks `passed`**).

---

## Histórico da Entrega Anterior (Projeto 1 — SQL Warehouse & Referência DuckDB)

Abaixo é preservada a documentação completa da primeira versão do repositório (coleta local via `run.sh`, entrega `267adc0cb454` no Databricks SQL e referência histórica em DuckDB):

A ideia é olhar para os trabalhos ligados a instituições brasileiras: como a contagem muda por ano e onde aparecem as instituições, cidades e temas de pesquisa. Para isso, juntei dados do OpenAlex com os municípios do IBGE.

Separei a coleta da transformação: uso Python para chamar as APIs e lidar com a paginação, e Databricks SQL para abrir as listas de afiliações, cruzar as fontes e publicar as tabelas. Mantive a primeira implementação com DuckDB para mostrar de onde parti. Os números de `RESULTADOS.md` pertencem àquela coleta histórica.

Para explorar os resultados da entrega anterior, comece por [Consumir a entrega publicada](#consumir-a-entrega-publicada). Para gerar outra entrega daquela versão, siga [Como rodar](#como-rodar). Para verificar os resultados, consulte [Testes](#testes). O [guia passo a passo](GUIA_PASSO_A_PASSO.md) documenta a primeira versão, em DuckDB.

O [README das APIs](docs/apis/README.md) traz as chamadas, os JSONs esperados, o cruzamento entre as fontes e a diferença entre o que o desafio pediu e a escolha de salvar indicadores em Parquet.

Na [apresentação do desafio](APRESENTACAO_DESAFIO.md), explico como escolhi o recorte, quais problemas encontrei nas afiliações e o que consegui concluir.

## Por que essas APIs?

Mantive a proposta inicial do repositório. O OpenAlex tem autores e instituições dentro de listas, o que permite praticar o desaninhamento em SQL. O IBGE entra com os códigos oficiais de município, estado e região. As duas fontes têm papéis diferentes e uma ligação que dá para explicar e conferir.

Comecei com DuckDB para testar o cruzamento no computador. Hoje ele é apenas um registro da primeira implementação: não é instalado, executado nem usado para aprovar a entrega. O Databricks SQL é o único motor de transformação e de conferência dos dados.

| Fonte | O que busco | Documentação |
|---|---|---|
| OpenAlex | Trabalhos, afiliações, localização das instituições e total do filtro por ano | [API](https://help.openalex.org/api/) |
| IBGE | Municípios e sua ligação com UFs e regiões | [Localidades](https://servicodados.ibge.gov.br/api/docs/localidades) |

## Por que usei SQL?

O item 2.2 do [enunciado](desafio/FT03_Engenharia_PRJ01_Python.pdf) pede desaninhar coleções complexas usando SQL. No OpenAlex, cada trabalho tem uma lista de autores, e cada autor pode ter uma lista de instituições. No [SQL de produção](sql/production_databricks.sql), o primeiro `explode` abre os autores; o segundo abre as instituições de cada autor.

Depois, usei SQL para remover afiliações repetidas, converter tipos, cruzar cidade e UF com o IBGE e calcular as contagens. Por exemplo: se dois autores de um trabalho são da mesma instituição, esse trabalho deve contar uma vez para ela, não duas.

**O que fica no Databricks?** Os JSONs e o manifesto ficam em um volume do Unity Catalog. O SQL Warehouse lê esses arquivos, cria as cinco tabelas Delta e grava os Parquets em outro diretório do volume de saída. O relatório de qualidade também fica nesse volume. O Python roda na máquina que inicia `run.sh`: consulta as APIs, envia os comandos ao warehouse e baixa uma cópia da entrega. Não é necessário ter o DuckDB em execução, nem existe um job agendado no workspace.

## O que a análise cobre

A execução entregue usa 2023, 2024 e 2025. São anos encerrados, mas a base ainda pode receber correções e novos registros desses períodos.

Há dois conjuntos de números, e essa diferença é importante:

- **Total nacional indexado:** vem de `meta.count`, a contagem do filtro brasileiro que o OpenAlex informa para cada ano.
- **Dados coletados:** 100 trabalhos por ano, ordenados por data de publicação crescente. Instituições, geografia, temas, citações e acesso aberto são calculados apenas nesses 300 trabalhos.

Esse recorte não é aleatório nem representa toda a pesquisa brasileira. A ordenação favorece o começo do ano e pode incluir datas preenchidas como 1º de janeiro. Não use os rankings do recorte como ranking nacional.

Os números da versão atual estão em [Exemplos no SQL Editor](#exemplos-no-sql-editor). [RESULTADOS.md](RESULTADOS.md) preserva a análise da primeira coleta e, por isso, tem outros valores.

## Consumir a entrega publicada

Publiquei o [notebook da entrega no Databricks](https://dbc-2fdc9022-48a2.cloud.databricks.com/editor/notebooks/3005477027307132?o=7474652586679119) na minha pasta do **Workspace**, em `fast-track-dados/entrega-267adc0cb454/01 - Conferir a entrega`. Deixei as sete consultas somente para leitura: assim consigo apresentar os números sem refazer a coleta nem alterar o catálogo. Para acompanhar, selecione o SQL Warehouse e use **Run all**. A primeira consulta mostra a série anual, a segunda confere os vínculos e a última lê o Parquet diretamente. O [arquivo SQL](sql/conferir_entrega.sql) contém as mesmas células. Para abrir o notebook e consultar os dados, é preciso ter permissão de leitura nos dois; não é necessário compartilhar credenciais.

Na mesma pasta do workspace fica `README.md`. No volume da entrega, em `arquivos/projeto/`, o arquivo `fast-track-dados-<commit>.zip` contém a versão do repositório usada para a apresentação, incluindo código, SQL, testes, documentação e resultados versionados. Não é preciso baixar esse ZIP para executar o notebook. Ele serve para consultar o código ou reproduzir o projeto fora do workspace. A coleta das APIs continua sendo iniciada pelo terminal, como descrito em [Como rodar](#como-rodar); não há job agendado.

**Não é preciso clonar o projeto, consultar o OpenAlex ou rodar o ETL para ler os resultados.** No workspace da entrega, abra **SQL Editor**, selecione o SQL Warehouse e clique em **Run**. Para navegar pelas colunas, use **Catalog → workspace → fast_track_run_267adc0cb454**. Quem só vai ler precisa de acesso ao workspace e ao warehouse (`CAN USE`), `USE CATALOG`, `USE SCHEMA` e `SELECT` nas tabelas. Para abrir arquivos diretamente, precisa também de `READ VOLUME` no respectivo volume. Ter acesso ao GitHub não concede acesso ao Databricks.

### Onde estão os dados

O [latest.json da entrega Databricks](output/databricks/latest.json) identifica a execução aprovada nesta cópia do projeto. Para outra execução, leia o campo `schema` antes de copiar as consultas. A existência de um schema no catálogo não significa que ele passou na auditoria.

### Por que existe uma pasta `runs`?

`runs` guarda **tentativas de execução**, não versões de um mesmo arquivo para juntar depois. Antes da coleta, o [programa que coordena as etapas](src/entrega_databricks.py) gera um ID aleatório de 12 caracteres hexadecimais e cria `output/databricks/runs/<id>/`. O ID não é uma data: ordenar as pastas pelo nome não revela a entrega mais recente. A separação permite investigar uma tentativa com falha sem sobrescrever uma entrega que alguém já está usando.

**Como ler um caminho real:** em `output/databricks/runs/267adc0cb454/production/year=2023/part-….snappy.parquet`, `267adc0cb454` identifica a execução; `production` é a tabela; `year=2023` é a partição; o último item é um arquivo com linhas de dados, não um programa. O Spark escolhe o nome `part-…`; o trecho comprido não identifica um artigo. Leia a **pasta da tabela** para incluir todos os anos e todas as partes. O SQL retira `year` das colunas do arquivo ao exportar: o leitor recupera esse valor do caminho. Achatar a estrutura de pastas perde essa informação.

### O que cada etapa cria

| Ordem | Quem executa e o que aparece | Por que existe e quem usa depois |
|---|---|---|
| 1. Preparar | No terminal, `run.sh` prepara `.venv/`, instala `requirements.txt` e inicia o Python. O Python abre a pasta da tentativa em `runs/`. | `.venv/` contém as ferramentas locais, não os resultados. Com `--output`, muda a pasta que contém `runs/` e `latest.json`, não o catálogo usado para transformar. |
| 2. Coletar trabalhos | [O coletor](src/extract.py) consulta o OpenAlex por ano, percorre páginas até o limite e grava `data/raw/<id>/works.json`. Se a lista de autores tem 100 ou mais entradas, busca o detalhe do trabalho antes de salvar. | Preserva os IDs, datas, citações, tema e listas de afiliações que o SQL vai abrir. Não é uma tabela pronta: vários autores podem citar a mesma instituição. |
| 3. Obter localização | Dos trabalhos, o Python tira os IDs das instituições brasileiras e consulta o OpenAlex em lotes de até 50. Salva `institutions.json`. A API do IBGE fornece `municipalities.json`. | O primeiro arquivo traz cidade e estado informados pela instituição; o segundo traz os nomes e códigos oficiais. O SQL precisa dos dois para localizar a instituição, não o endereço de cada pesquisador. |
| 4. Registrar a origem | O Python escreve `manifest.json` junto aos três JSONs: fontes, horário UTC, período, critério de seleção, total disponível e coletado por ano, indicadores de completude e hashes SHA-256. | Permite saber **o que** entrou e reutilizar exatamente os mesmos dados. `--from-raw` começa por esses quatro arquivos, sem refazer chamadas às APIs. |
| 5. Receber no Databricks | A CLI autenticada envia comandos ao warehouse para criar o schema `workspace.fast_track_run_<id>` e o volume `arquivos`. Por padrão, copia os quatro arquivos para `arquivos/raw/`. Com `--remote-raw`, lê o volume informado. | O programa compara os hashes dos três JSONs com o manifesto e os quatro arquivos do volume com a cópia local. Uma divergência interrompe a tentativa antes de criar as tabelas. |
| 6. Transformar | O warehouse executa os cinco `sql/*_databricks.sql`: cria `production` primeiro, depois `annual`, `institution_annual`, `geography` e `topics` como tabelas Delta. | São os dados para consultar no catálogo. `production` tem uma linha por vínculo; os agregados respondem perguntas por ano, instituição, território e tema. O [dicionário das tabelas](#exemplos-no-sql-editor) explica os campos e os denominadores. |
| 7. Auditar e exportar | [A auditoria](src/databricks_quality.py) consulta as tabelas no warehouse. Se passar, o warehouse grava `arquivos/parquet/<tabela>/year=<ano>/`. O Python baixa cada partição para `runs/<id>/<tabela>/year=<ano>/` e confere contagem e compressão Snappy com PyArrow. | O Parquet é a cópia portátil da tabela Delta. Na entrega oficial são 15 arquivos: cinco tabelas, três anos e um arquivo por partição **nesta execução**. Outras execuções podem gerar mais partes. |
| 8. Publicar | Depois da conferência, o Python grava `quality_report.json` em `runs/<id>/` e envia uma cópia à raiz do volume. Escreve `.latest-<id>.json` temporariamente e o renomeia para `latest.json`. | `run_id` identifica a tentativa; `schema` indica onde consultar; `path` aponta para a cópia local aprovada, relativo à pasta do apontador. O temporário evita deixar um `latest.json` escrito pela metade. Não é um segundo relatório. |

**Se algo parar no meio:** o tratamento de exceções grava o relatório **local** com `status: failed` e `error_type`. Dependendo da etapa, pode haver apenas o relatório, ou já existirem brutos, tabelas ou partições. Eles não são apagados automaticamente nem promovidos a entrega. Por isso o critério é o apontador e o relatório, não a presença de arquivos ou de um marcador `_SUCCESS` do Spark. Esse marcador se refere à escrita de uma saída, não à aprovação do fluxo inteiro.

**Como interpretar o relatório aprovado:** `raw_volume` localiza a entrada; `volume` localiza a saída; `source_manifest` conserva a origem da coleta. `checks` contém o resultado de cada regra, `tables` informa linhas e proporção de nulos por coluna, e `warnings` lista avisos que não impediram a publicação. Exemplo: a taxa de crescimento do primeiro ano é nula porque não há ano anterior. Já `incomplete_collection` significa que nem todos os trabalhos disponíveis na fonte foram coletados; não quer dizer que faltou um Parquet.

**Experimente no clone, sem acessar as APIs nem iniciar o warehouse:** execute na raiz do projeto. O exemplo segue o apontador em vez de depender de um ID escrito à mão.

```bash
python3 - <<'PY'
import json
from pathlib import Path

base = Path("output/databricks")
ponteiro = json.loads((base / "latest.json").read_text())
pasta = base / ponteiro["path"]
relatorio = json.loads((pasta / "quality_report.json").read_text())
print("Execução:", ponteiro["run_id"], "| Auditoria:", relatorio["status"])
for tabela, resumo in sorted(relatorio["tables"].items()):
    arquivos = list((pasta / tabela).glob("year=*/*.parquet"))
    print(tabela, "| linhas no relatório:", resumo["rows"], "| arquivos:", len(arquivos))
PY
```

Na entrega `267adc0cb454`, a primeira linha deve indicar `passed` e cada tabela deve mostrar três arquivos. Esse comando ajuda a localizar o material; **não valida seu conteúdo**. Para comparar as linhas de cada Parquet com as tabelas Delta, siga [Testes](#testes).

### O que versionar em `output/`

Para reproduzir a **entrega oficial** sem acessar o workspace, mantenho juntos o `output/databricks/latest.json`, o `quality_report.json` da pasta indicada em `path` e os Parquets dessa execução, com suas pastas `year=...`. O relatório diz se os dados passaram nos checks; os Parquets são os dados que a pessoa vai ler. Só o relatório não substitui a base.

| Execução em `output/databricks/runs/` | O que ficou no Git | Como usar |
|---|---|---|
| `267adc0cb454` | 15 Parquets e relatório aprovado | Entrega oficial indicada pelo `latest.json` e usada no notebook. |
| `d3e482fb390c` | 15 Parquets e relatório aprovado | Registro de outra execução com o mesmo conteúdo nas cinco tabelas. Não some essas linhas às da entrega oficial. |
| `50743c61fd9a` | Apenas o relatório de falha (`TimeoutExpired`) | Histórico do problema de upload; não é um dataset para análise. |

Não é necessário publicar toda tentativa futura. Para um teste, use `--output data/teste-databricks`, que fica fora do Git. Para promover uma nova entrega, confira o relatório, as partições e as contagens e versione juntos o apontador e os arquivos correspondentes. Os JSONs brutos locais e os marcadores internos do Spark (como `_SUCCESS`) não fazem parte dessa entrega. `output/latest.json` pertence à primeira versão do projeto, não à entrega Databricks.

| Objeto | Local conferido no workspace | Para que serve |
|---|---|---|
| Entrada da execução `267adc0cb454` | `/Volumes/workspace/fast_track_piloto/brutos/e33804f6cb6e` | `works.json`, `institutions.json`, `municipalities.json` e `manifest.json`. A execução reutilizou estes quatro arquivos; não os procure em `arquivos/raw` nesta entrega. |
| Dados tratados | `workspace.fast_track_run_267adc0cb454` | Cinco **tabelas Delta gerenciadas**. É a opção recomendada para SQL, gráficos e análises. |
| Exportação | `/Volumes/workspace/fast_track_run_267adc0cb454/arquivos/parquet` | Cinco pastas, uma por tabela. Cada uma tem as partições `year=2023`, `year=2024` e `year=2025`. |
| Auditoria | `/Volumes/workspace/fast_track_run_267adc0cb454/arquivos/quality_report.json` | Contagens, proporção de nulos, checks, aviso e manifesto. Há uma [cópia no Git](output/databricks/runs/267adc0cb454/quality_report.json). |
| Entrega histórica | `workspace.fast_track_dados` | Cinco **views** dos Parquets originais. Elas não acompanham novas execuções. A diferença entre os 591 pares históricos e os 592 atuais é de coleta, não de formato. |

### Qual tabela consultar

| Pergunta | Tabela | O que uma linha representa | Linhas Delta / Parquet |
|---|---|---|---:|
| Quais instituições estão ligadas a um trabalho? | `production` | Trabalho + instituição brasileira; contém título, data, acesso aberto, citações e correspondência geográfica | 592 / 592 |
| Qual o total informado pelo OpenAlex e quanto foi coletado? | `annual` | Ano; separa o total da fonte dos indicadores do recorte | 3 / 3 |
| Quantos trabalhos do recorte estão ligados a uma instituição? | `institution_annual` | Ano + ID da instituição | 313 / 313 |
| Como o recorte se distribui pelo território? | `geography` | Ano + nível (`municipio`, `estado` ou `regiao`) + ID do local | 234 / 234 |
| Quais são os temas principais? | `topics` | Ano + tema principal; traz quantidade e proporção de acesso aberto | 270 / 270 |

### Exemplos no SQL Editor

**O que saiu da coleta aprovada (`267adc0cb454`):**

| Ano | Trabalhos disponíveis no filtro | Trabalhos coletados | Acesso aberto / conhecido | Citações dos coletados |
|---:|---:|---:|---:|---:|
| 2023 | 300.048 | 100 | 92 / 100 | 11.045 |
| 2024 | 312.329 | 100 | 93 / 100 | 10.966 |
| 2025 | 300.671 | 100 | 93 / 100 | 6.547 |

Aqui só a segunda coluna vem do total da fonte. Por exemplo, 93 dos 100 trabalhos coletados em 2025 tinham acesso aberto. Isso não permite dizer que 93% dos 300.671 trabalhos daquele ano tinham acesso aberto. As citações também são uma fotografia da data de coleta.

No cruzamento com o IBGE, 568 vínculos tiveram correspondência direta e 24 precisaram da tradução de `Federal District` para `Distrito Federal`. Os dois grupos somam os 592 vínculos. Esse resultado descreve esta coleta; o código preserva o vínculo mesmo quando outra coleta não encontra o município.

<details>
<summary>Dicionário das cinco tabelas: campos, tipos e cuidados de leitura</summary>

| Tabela | Campos e tipos no catálogo | Leitura |
|---|---|---|
| `production` | `work_id`, `title`, `topic_id`, `topic`, `institution_id`, `institution_name`: STRING; `year`: INT; `publication_date`: DATE; `citations`: BIGINT; `is_oa`: BOOLEAN | Os IDs identificam as entidades no OpenAlex. `topic` é o tema principal. Uma citação desconhecida não é zero; acesso desconhecido não é `false`. |
| `production` (localização) | `city_source`, `state_source`: STRING; `municipality_id`: BIGINT; `municipality`, `state_code`, `state`, `region`, `geo_status`: STRING | As duas primeiras colunas preservam a origem. As seguintes registram a correspondência no IBGE; `geo_status` explica o resultado do cruzamento. |
| `annual` | `year`, `works_count`, `source_available_works`, `citations`, `oa_known`, `oa_count`: BIGINT; `oa_share`, `collection_coverage`, `national_growth_rate`, `sample_growth_rate`: DOUBLE | `oa_share` divide abertos pelos conhecidos. Cobertura divide coletados por disponíveis. As taxas comparam com o ano anterior e ficam nulas no primeiro ano. |
| `institution_annual` | `year`: INT; `institution_id`, `institution_name`: STRING; `works_count`: BIGINT | Contagem distinta por instituição e ano. Some apenas se a pergunta for sobre vínculos, não sobre trabalhos únicos do país. |
| `geography` | `year`: INT; `level`, `location_id`, `location_name`: STRING; `works_count`: BIGINT; `share_of_collected_works`: DOUBLE | O ID depende do nível: código municipal, sigla da UF ou nome da região. O denominador é a quantidade de trabalhos coletados no ano. |
| `topics` | `year`: INT; `topic_id`, `topic`: STRING; `works_count`: BIGINT; `oa_share`: DOUBLE | Contagem por tema principal. `Não informado` mantém no recorte os trabalhos sem tema; o ID pode ser nulo. |

Para conferir os tipos diretamente: `DESCRIBE TABLE workspace.fast_track_run_267adc0cb454.production;`. Troque apenas o nome final para examinar outra tabela.

</details>

**1. Conferir a base.** O resultado deve ser **592 vínculos, 300 trabalhos e 209 instituições**. Não some as citações de `production` para obter o total nacional: ali um mesmo artigo pode aparecer em várias instituições. Para as citações do *recorte*, use `annual.citations`.

```sql
SELECT count(*) AS vinculos, count(DISTINCT work_id) AS trabalhos,
       count(DISTINCT institution_id) AS instituicoes
FROM workspace.fast_track_run_267adc0cb454.production;
```

**2. Ler a série anual.** As colunas `total_na_fonte` e `coletados` respondem a perguntas diferentes. Os valores esperados são 300.048 e 100 (2023), 312.329 e 100 (2024), 300.671 e 100 (2025).

```sql
SELECT year, source_available_works AS total_na_fonte, works_count AS coletados,
       round(100 * collection_coverage, 4) AS cobertura_pct,
       round(100 * oa_share, 1) AS acesso_aberto_pct
FROM workspace.fast_track_run_267adc0cb454.annual ORDER BY year;
```

**3. Explorar o recorte de 2025.** Execute as consultas separadamente. Use o ID, não só o nome, ao cruzar instituições; filtre o nível geográfico para não misturar municípios com estados.

```sql
SELECT institution_id, institution_name, works_count
FROM workspace.fast_track_run_267adc0cb454.institution_annual
WHERE year = 2025 ORDER BY works_count DESC, institution_id LIMIT 10;

SELECT location_name, works_count, round(100 * share_of_collected_works, 1) AS participacao_pct
FROM workspace.fast_track_run_267adc0cb454.geography
WHERE year = 2025 AND level = 'estado' ORDER BY works_count DESC, location_id;

SELECT topic, works_count, oa_share
FROM workspace.fast_track_run_267adc0cb454.topics
WHERE year = 2025 ORDER BY works_count DESC, topic LIMIT 10;
```

### Consumir os arquivos sem criar tabelas

No SQL Editor, a função `read_files` permite conferir a exportação contra a tabela Delta. Leia a pasta de **uma** tabela por vez e preserve `year=...`: o ano está no nome da partição.

```sql
SELECT year, count(DISTINCT work_id) AS trabalhos
FROM read_files('/Volumes/workspace/fast_track_run_267adc0cb454/arquivos/parquet/production',
                format => 'parquet', partitionColumns => 'year')
GROUP BY year ORDER BY year;
```

Sem acesso ao workspace, a [entrega no repositório](output/databricks/runs/267adc0cb454) contém os mesmos dados tratados. Na raiz do clone, com `requirements.txt` instalado, este exemplo usa Python e PyArrow, sem OAuth nem acesso às APIs:

```python
import json
from pathlib import Path
import pyarrow.parquet as pq

base = Path("output/databricks")
entrega = base / json.loads((base / "latest.json").read_text())["path"]
anual = pq.read_table(entrega / "annual", partitioning="hive")
linhas = anual.select(["year", "source_available_works", "works_count"]).to_pylist()
print(sorted(linhas, key=lambda linha: linha["year"]))
```

## Como rodar

**Só quer ver os resultados?** Abra o notebook em [Consumir a entrega publicada](#consumir-a-entrega-publicada). O botão **Run all** consulta o que já existe. O roteiro abaixo é para quem vai executar pelo terminal; ele distingue a conferência da entrega existente da criação de outra.

### Primeira execução

**1. Preparar a máquina.** Use Bash, Git e Python com `venv` (versão testada: Python 3.13). Para falar com o workspace, instale a [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install). No terminal:

```bash
git clone https://github.com/pedropalmieri/fast-track-dados.git
cd fast-track-dados
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
```

O resultado esperado é `OK` nos 16 testes. Eles usam respostas simuladas e arquivos pequenos: passar aqui confirma o funcionamento local, não a conexão com as APIs ou com o Databricks.

**2. Confirmar o acesso.** Substitua o endereço abaixo pelo do seu workspace. O login abre o navegador; não cole senha nem token no código.

```bash
databricks auth login --host https://SEU-WORKSPACE --profile fast-track
databricks warehouses list --profile fast-track
```

Com um único warehouse, o programa seleciona o ID automaticamente. Se a lista tiver mais de um, rode `export DATABRICKS_WAREHOUSE_ID='ID_ESCOLHIDO'`. Em outro workspace, as tabelas da apresentação não existem automaticamente: você pode criar sua própria execução se tiver permissão de escrita no catálogo `workspace`.

**3. Conferir a entrega existente (somente leitura).** No workspace da apresentação, execute:

```bash
.venv/bin/python -m src.conferir_publicacao
```

Para cada uma das cinco tabelas, espere `0` em `faltam_no_parquet` e `sobram_no_parquet`. É o warehouse que compara os dados. O terminal recebe apenas as contagens.

**4. Criar uma execução pequena.** Este passo consulta as APIs e **cria objetos no Databricks**. Comece com três trabalhos para aprender o caminho sem trocar a entrega de apresentação:

```bash
./run.sh --start-year 2025 --end-year 2025 --per-page 3 --output data/primeira-execucao
cat data/primeira-execucao/latest.json
```

**5. Abrir o que acabou de gerar.** No arquivo acima, `schema` é o nome a procurar em **Catalog → workspace**. Abra `annual`: a execução solicitou um único ano. O campo `path` indica a pasta dentro de `data/primeira-execucao/` que contém o relatório `quality_report.json`. Procure `status: passed`; `incomplete_collection` é esperado numa coleta limitada. Se o comando falhar, abra o relatório da **tentativa**, em `runs/<id>/`, e não o de uma execução anterior.

O notebook da apresentação aponta para um schema fixo, e `src.conferir_publicacao` lê `output/databricks/latest.json`. Nenhum dos dois muda de destino só porque você passou `--output`. Para examinar a sua execução, use o `schema` indicado no passo 5 nas [consultas de exemplo](#exemplos-no-sql-editor).

### Caminho dos dados

1. **Entrada:** `./run.sh` coleta as duas APIs. Para reusar a coleta sem acessar as fontes, execute `./run.sh --from-raw data/raw/ID_DA_COLETA`. O Python confere os hashes e envia apenas os três JSONs e o manifesto ao volume da execução.
2. **Transformação:** o warehouse cria cinco tabelas Delta em `workspace.fast_track_run_<id>`. O SQL de `production` desaninha e cruza as fontes; as outras quatro tabelas agregam esses resultados. Cada execução tem seu próprio schema para não misturar coletas.
3. **Qualidade:** antes de exportar, o comando confere tipos, chaves, proporção de nulos, datas, anos, cobertura e participações. A cobertura compara os totais do manifesto com o recorte processado. Uma coleta parcial gera aviso; uma inconsistência impede a aprovação.
4. **Saída:** o warehouse grava Parquets Snappy por tabela e ano no volume `arquivos/parquet`. O Python baixa os arquivos, verifica compressão e contagem em cada partição e salva o relatório. Só então atualiza `output/databricks/latest.json`. Use o `schema` desse arquivo para consultar as cinco tabelas via SQL. A entrega histórica em `output/latest.json` e suas views não são substituídas.

O DuckDB não participa dessas quatro etapas. Os schemas, volumes e tabelas de execuções anteriores permanecem disponíveis; não há exclusão automática.

**Execução validada: `267adc0cb454`.** A primeira tentativa de repetir o upload excedeu o tempo limite e não foi publicada. Na execução aprovada, reutilizei os brutos do piloto, conferi os quatro hashes e processei os dados no warehouse. As 19 verificações passaram; o aviso de coleta parcial é esperado para 100 trabalhos por ano. Conferi os 15 Parquets Snappy contra o DuckDB usando os mesmos JSONs: zero diferenças nas cinco tabelas. Contagens: `production` 592, `annual` 3, `institution_annual` 313, `geography` 234 e `topics` 270. O [relatório desta execução](output/databricks/runs/267adc0cb454/quality_report.json) acompanha os arquivos.

```sql
SELECT year, source_available_works, works_count, oa_count, citations
FROM workspace.fast_track_run_267adc0cb454.annual
ORDER BY year;
```

Para reprocessar sem repetir o upload, acrescente `--remote-raw /Volumes/CATALOGO/SCHEMA/VOLUME/PASTA` ao `--from-raw`. O comando compara os hashes SHA-256 dos três JSONs **e do manifesto** no volume com a cópia local antes de usar a pasta.

O `run.sh` prepara `.venv` se ela não existir, instala as versões de `requirements.txt` e executa o pipeline. Por padrão, usa os três anos anteriores ao ano atual, com uma página de 100 trabalhos por ano. Para repetir **o período e o tamanho do recorte** da apresentação e aprovar uma nova saída no destino padrão (os dados das APIs podem ter mudado):

```bash
./run.sh --start-year 2023 --end-year 2025 --max-pages 1 --per-page 100
```

**Escolha o modo antes de executar.** Rodar o pipeline exige escrita; não é necessário para quem só quer consultar. O perfil precisa usar o warehouse e criar schema, volume e tabelas em `workspace`; se reutilizar brutos de outro schema, também precisa de leitura no volume de origem.

| Quero fazer o quê? | Entrada e opções | O que muda |
|---|---|---|
| Fazer uma coleta nova | `--start-year` e `--end-year` (anos encerrados, desde 1900); `--max-pages` por ano e `--per-page` entre 1 e 100; `--interval` em segundos (padrão 1) | Consulta OpenAlex e IBGE, cria brutos locais e envia para um novo volume. Repetir o período não congela o conteúdo das APIs. |
| Usar minha coleta local | `--from-raw data/raw/ID_DA_COLETA` | Lê o período e a cobertura do manifesto; dispensa as APIs, mas faz upload dos quatro arquivos. |
| Usar a mesma entrada já no volume | `--from-raw` **e** `--remote-raw` | Confere os quatro hashes; evita o upload. Só o caminho remoto não basta: a cópia local também é necessária. |
| Fazer um teste sem trocar o apontador principal | Acrescentar `--output data/teste-databricks` | Isola a saída local. Ainda cria um schema e um volume reais no Databricks. |

Em um clone novo, os brutos **não** acompanham o Git. Para repetir a transformação da entrega aprovada, primeiro baixe a entrada já conferida no volume. Os comandos abaixo usam o perfil `fast-track` e um destino local separado:

```bash
mkdir -p data/reproducao/brutos
databricks fs cp -r dbfs:/Volumes/workspace/fast_track_piloto/brutos/e33804f6cb6e \
  data/reproducao/brutos --profile fast-track
./run.sh --from-raw data/reproducao/brutos \
  --remote-raw /Volumes/workspace/fast_track_piloto/brutos/e33804f6cb6e \
  --output data/reproducao/saida
```

Não é preciso ativar o ambiente para usar `run.sh`. Se ele já estiver preparado, também dá para executar direto:

```bash
.venv/bin/python -m src.entrega_databricks --start-year 2023 --end-year 2025
```

### Chave do OpenAlex

A consulta pequena funcionou sem chave na execução de 22/11/2026. Nesse caso, o orçamento de uso é compartilhado pelo IP. Para seguir o cursor além da primeira página, configure sua chave gratuita no ambiente:

```bash
export OPENALEX_API_KEY='sua-chave'
./run.sh --start-year 2023 --end-year 2025 --max-pages 5
```

A chave é lida com `os.getenv` e não deve entrar no Git. O projeto não carrega `.env` automaticamente. Se você usar esse arquivo por conta própria, ele já está no `.gitignore`. O IBGE não precisa de chave.

Mais páginas aumentam o recorte; não garantem coleta completa. Confira `complete` e `coverage` no relatório. Veja as regras atuais de [autenticação](https://help.openalex.org/api/authentication/) e [paginação](https://help.openalex.org/api/paging/), pois os limites do serviço podem mudar.

### Reprocessar sem consultar as APIs

Os JSONs brutos ficam em `data/raw/<id-da-execucao>/`, fora do Git. Depois de uma coleta:

```bash
.venv/bin/python -m src.entrega_databricks --from-raw data/raw/ID_DA_COLETA
```

Troque `ID_DA_COLETA` pela pasta gerada no seu computador. O comando confere os hashes dos arquivos antes de usar os dados. Os brutos da entrega não estão no repositório; os Parquets finais e o relatório estão. Uma nova consulta pode trazer números diferentes porque as APIs mudam.

### Por que organizei o projeto assim

**Comecei pela unidade de contagem.** Imagine um artigo com três autores: dois da universidade A e um da B. São três autores, duas afiliações institucionais distintas e **um** trabalho. Resolvi primeiro esse caso no [SQL de `production`](sql/production_databricks.sql). Guardo duas linhas, uma por par trabalho–instituição. No [resumo anual](sql/annual_databricks.sql), volto ao ID do trabalho antes de somar as citações. Foi essa diferença, e não o número de arquivos, que determinou a divisão das tabelas.

**Guardo a entrada antes de transformá-la.** Se uma cidade não casar com o IBGE, posso consultar o nome que veio da fonte, corrigir a regra e reprocessar o mesmo JSON. Se eu baixar tudo de novo, não saberei se o resultado mudou por causa do SQL ou porque a API foi atualizada. O manifesto registra de qual coleta se trata; os hashes ajudam a confirmar que usei os arquivos certos.

**Delta e Parquet têm papéis diferentes.** No Databricks, uso as tabelas Delta para responder perguntas em SQL sem procurar pastas. Para entregar o resultado fora do workspace, exporto Parquets separados por ano. Em vez de supor que a exportação é igual à tabela, comparo os dois no próprio warehouse. Publico em um schema novo porque uma tentativa que falhou no meio não deve tomar o lugar da última execução aprovada.

**O que ficou da primeira versão?** O [guia histórico](GUIA_PASSO_A_PASSO.md) e os [arquivos do piloto](historico/duckdb) mostram a abordagem inicial. Hoje não há dois pipelines para executar nem duas tecnologias para instalar: o Python coordena a coleta e o Databricks SQL transforma e confere os dados.

### Consultar as views no Databricks

Na migração, os três agregados complementares têm consultas próprias em `sql/`:
`institution_annual_databricks.sql` conta trabalhos por ID de instituição e ano;
`geography_databricks.sql` conta trabalhos distintos por local e divide pelo total **coletado** no ano;
`topics_databricks.sql` usa cada trabalho uma vez para calcular temas e acesso aberto.
O marcador `{{schema}}` representa o schema da execução, não o da entrega histórica.

Na raiz do repositório, use Python e a Databricks CLI autenticada para ler as views de `workspace.fast_track_dados` pelo SQL Warehouse. Essa integração é opcional: não executa o ETL, não publica arquivos e não precisa de chave do OpenAlex. As views refletem a entrega carregada no volume, não uma nova execução local.

```bash
python3 -m src.consultar_views annual
python3 -m src.consultar_views geography --ano 2025 --limite 10
```

Aceita `annual`, `production`, `institution_annual`, `geography` e `topics`. Retorna uma lista JSON com os nomes das colunas da view; a API representa valores não nulos como texto. Sem `--ano`, consulta todos os anos. O limite padrão é 20 linhas e o máximo por chamada é 100.

Em uma máquina nova, instale a [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) e execute `databricks auth login --host https://SEU-WORKSPACE --profile fast-track`, substituindo o endereço pelo do seu workspace. Autorize no navegador; não coloque tokens no projeto. O perfil precisa poder usar o warehouse, catálogo e schema, e consultar as views. Para usar outro perfil, defina `DATABRICKS_CONFIG_PROFILE`. O comando seleciona automaticamente o único warehouse disponível; havendo vários, escolha um ID com `databricks warehouses list --profile fast-track` e defina `DATABRICKS_WAREHOUSE_ID`.

## Como organizei

```text
src/
  config.py       período e limites da coleta
  http_client.py  chamadas HTTP, intervalo e novas tentativas
  extract.py      coleta e manifesto dos arquivos brutos
  entrega_databricks.py  organiza o fluxo principal e confere os Parquets baixados
  warehouse.py           envia SQL e arquivos usando a conta autenticada na CLI
  databricks_quality.py  consulta as cinco tabelas para montar o relatório
  conferir_publicacao.py compara as tabelas Delta com os Parquets no próprio warehouse
  consultar_views.py     lê as views da entrega histórica
  pipeline.py, transform.py, quality.py, persist.py  fluxo local de referência
sql/
  *_databricks.sql  uma consulta por tabela final no warehouse
  transform.sql     consultas da referência DuckDB
docs/apis/        chamadas das APIs, exemplos JSON e regras do cruzamento
tests/            testes com dados pequenos e respostas simuladas
output/
  databricks/latest.json  schema e caminho da última entrega Databricks aprovada
  databricks/runs/<id>/   relatório e cópia local dos Parquets do warehouse
  latest.json, runs/      entrega histórica
```

Separei os arquivos por responsabilidade para conseguir corrigir uma etapa sem mexer no fluxo todo. Não usei camadas ou ferramentas extras que não eram necessárias para executar o desafio.

## O que acontece no tratamento

1. Converto ano, data, citações e acesso aberto para os tipos usados na análise. Uma data inválida fica nula e reprova a validação.
2. Mantenho citações e acesso aberto desconhecidos como nulos. Tema ausente recebe `Não informado`. Não trato dado ausente como zero.
3. Removo trabalhos repetidos pelo ID. Também removo afiliações repetidas do mesmo trabalho, comuns quando há vários autores na mesma instituição.
4. Uso `explode` no Databricks SQL (`json_each` na referência DuckDB) para abrir as listas de autores e instituições. Depois mantenho as instituições brasileiras.
5. Cruzo cidade e UF com o IBGE. Padronizo caixa e acentos e trato `Federal District` como `Distrito Federal`. Não faço aproximação por semelhança de nome.
6. Calculo contagens por ano, instituição, localidade e tema principal, além de participação geográfica, acesso aberto, citações e variação anual.

O total nacional vem de `meta.count` da API. Para citações e acesso aberto do recorte, uso `works`, com trabalhos distintos. Os indicadores por instituição e localidade contam trabalhos distintos em cada grupo. Assim, as várias afiliações não multiplicam as métricas de um mesmo trabalho.

Um trabalho pode aparecer em mais de uma cidade ou estado. Por isso, as participações geográficas podem somar mais de 100%. A localização é da instituição cadastrada, não necessariamente do campus de cada autor. Uso o tema principal do trabalho, sem abrir todos os temas em múltiplas contagens.

## Qualidade e saída

A auditoria verifica tipos, campos obrigatórios, proporção de nulos por coluna, chaves únicas, datas, intervalos e contagens antes e depois dos cruzamentos. Ela também confere a cobertura informada pela fonte.

No Databricks, uma chave repetida reprova a tabela. Já um município desconhecido não apaga o trabalho: o campo fica nulo e sua proporção aparece em `tables.production.null_ratio`. O aviso `incomplete_collection` significa que a coleta não esgotou os trabalhos disponíveis na fonte; não significa que faltou baixar um arquivo Parquet.

| Pasta na execução | Conteúdo | Uma linha representa |
|---|---|---|
| `production/` | Base tratada com afiliações e geografia | Trabalho + instituição brasileira |
| `annual/` | Totais, cobertura, variação, acesso aberto e citações | Ano |
| `institution_annual/` | Trabalhos distintos por instituição | Ano + instituição |
| `geography/` | Contagem e participação por município, UF e região | Ano + nível + localidade |
| `topics/` | Contagem por tema principal | Ano + tema |

Todos os Parquets usam Snappy e pastas `year=2023`, por exemplo. `quality_report.json` fica na mesma execução. O pipeline confere a quantidade de linhas e a compressão antes de atualizar o apontador (`output/databricks/latest.json` no Databricks; `output/latest.json` na referência DuckDB).

Em `annual`, `source_available_works` é o total do filtro da API e `national_growth_rate` é sua variação anual. `works_count`, `oa_share`, `citations` e `sample_growth_rate` vêm do recorte. `collection_coverage` mostra a fração coletada. Cobertura e proporções ficam entre 0 e 1. Já `national_growth_rate` e `sample_growth_rate` podem ser negativas ou maiores que 1. Multiplique por 100 para mostrar em porcentagem: por exemplo, `-0.04` significa queda de 4%. Em acesso aberto, o denominador usa os trabalhos com esse campo conhecido (`oa_known`).

## Testes

**Validação atual (sem DuckDB).** Execute `.venv/bin/python -m src.conferir_publicacao` com a CLI autenticada. O comando usa o schema de `output/databricks/latest.json` e compara as cinco tabelas Delta com os respectivos Parquets no volume, em ambos os sentidos. Não cria tabelas nem baixa dados. Zero em `faltam_no_parquet` e `sobram_no_parquet` indica igualdade; qualquer diferença retorna código de erro. Na entrega `267adc0cb454`, todos os resultados foram zero.

Os 16 testes offline atuais passaram em um ambiente limpo sem DuckDB. Os oito testes exclusivos da primeira versão foram arquivados, não executados. Os registros abaixo descrevem verificações **anteriores** à separação e não são instruções para repetir comparações entre motores.

**Teste novo, com retomada de upload.** Rodei `./run.sh` com `--start-year 2025 --end-year 2025 --per-page 3` e saída isolada. O Python coletou as duas APIs. A tentativa `f19086aa5ce1` excedeu os 300 segundos no envio de `municipalities.json`; não tratei essa tentativa como aprovada. Antes de coletar tudo outra vez, conferi os arquivos no volume, completei a etapa de envio e reutilizei os mesmos brutos:

```bash
./run.sh --from-raw data/raw/f19086aa5ce1 \
  --remote-raw /Volumes/workspace/fast_track_run_f19086aa5ce1/arquivos/raw \
  --output data/teste-databricks
```

Esse comando pressupõe os brutos no computador; em outro clone baixe a pasta do volume primeiro, como em **Como rodar**. Ele confere os quatro hashes e cria um novo schema (não tenta continuar escrevendo na tabela de uma tentativa anterior). A execução aprovada foi `f1756ccab8f5`: 3 vínculos, 1 linha anual, 3 linhas por instituição/ano, 7 linhas geográficas e 3 temas/ano. O relatório em `workspace.fast_track_run_f1756ccab8f5.arquivos` registrou 19 checks aprovados e apenas `incomplete_collection`. A comparação das cinco saídas com o DuckDB também retornou zero diferenças. A entrega principal de 300 trabalhos permaneceu intacta.

**Conferência do notebook e dos arquivos publicados.** Executei as sete consultas de `sql/conferir_entrega.sql` no SQL Warehouse. Além de contar linhas, comparei cada tabela Delta com seus Parquets usando `EXCEPT ALL` nos dois sentidos, selecionando as mesmas colunas na mesma ordem (inclusive o ano da partição). Nas cinco comparações não faltou nem sobrou linha. Esse teste verifica o conteúdo da exportação, enquanto a comparação com DuckDB verifica a transformação usando os mesmos brutos.

**Conferência em 29/11/2026 (sem nova coleta).** Executei os 24 testes locais e comparei todas as linhas das cinco saídas com o DuckDB nos mesmos brutos: nenhuma diferença. No workspace, conferi os tipos dos objetos, li as cinco tabelas e os Parquets correspondentes e executei os seis exemplos SQL da seção de consumo. Cada tabela tinha três arquivos, com as contagens indicadas acima. O `quality_report.json` remoto era idêntico à cópia versionada: 19 checks aprovados e um aviso de coleta parcial. O exemplo com PyArrow leu os resultados anuais sem usar o workspace.

Há duas perguntas diferentes aqui. **Se um download vier incompleto, a última entrega continua disponível?** A suíte offline simula duas linhas no warehouse e apenas uma no Parquet baixado. O teste exige que a tentativa seja marcada como falha e que `latest.json` continue apontando para a entrega anterior.

**O fluxo funciona partindo das APIs, sem brutos preparados?** Na execução isolada `35a42fbc787b`, coletei três trabalhos de 2025 sem `--from-raw` nem `--remote-raw`. O upload, as cinco tabelas Delta, os Parquets e o relatório foram gerados na mesma execução. No Catalog Explorer, o volume `workspace.fast_track_run_35a42fbc787b.arquivos` contém `raw/`, `parquet/` e `quality_report.json`. Foram 19 checks aprovados; o aviso de coleta parcial é esperado para três trabalhos. Foi um teste do caminho dos dados, não uma nova análise de 2025.

Para repetir esse teste sem trocar o apontador da entrega principal:

```bash
./run.sh --start-year 2025 --end-year 2025 --per-page 3 --output data/teste-databricks
```

O comando acima usa as APIs e o warehouse. Para rodar **somente os testes locais**, use:

```bash
.venv/bin/python -m unittest discover -s tests -v
```

Os testes atuais não chamam as APIs. Exercitam a coleta, o cliente HTTP, a consulta de views e os bloqueios de publicação. Para verificar os dados reais, use o relatório de qualidade e a conferência Delta × Parquet no warehouse.

Os problemas encontrados durante a implementação estão em [APRENDIZADOS.md](APRENDIZADOS.md).

## Conferência histórica (DuckDB)

Na revisão de 23/11/2026, rodei os 17 testes novamente e todos passaram. Também baixei uma cópia pública do repositório, instalei as dependências e executei `run.sh` com as duas APIs reais. O fluxo terminou com a auditoria aprovada e gerou os 15 Parquets com Snappy e partição por ano.

Na consulta de hoje, os 300 trabalhos geraram 595 pares de trabalho e instituição. A coleta entregue, feita em 22/11, tem 591 pares. Mantive os arquivos de 22/11 em `output/`, porque são eles que sustentam os números de `RESULTADOS.md` e da apresentação. Fiz o teste de hoje em outra pasta para não misturar as duas execuções.

Essa diferença reforça o cuidado com a origem dos dados: as fontes podem mudar entre consultas. Para conferir os números apresentados, use os Parquets indicados em `output/latest.json`. Uma nova execução testa o fluxo com os dados disponíveis naquele momento e pode trazer outros resultados. O aviso de coleta parcial continua esperado pelo limite de uma página por ano.

## Se der problema

- Erro 401 ou 403: confira a chave e as regras de acesso do OpenAlex.
- Erro 429 ou 5xx: o cliente tenta de novo, com espera crescente e respeito ao `Retry-After`. Depois de quatro tentativas, para.
- Falha de conexão: confira a rede. Há timeout de conexão e leitura.
- Qualidade reprovada: veja os checks em `quality_report.json`. Não há Parquet novo nessa execução.
- Outras falhas: no fluxo Databricks, abra `quality_report.json` na pasta da tentativa e confira `error_type`. No fluxo histórico DuckDB, o arquivo correspondente é `failure.json`.

O programa retorna código diferente de zero em caso de falha. A última entrega aprovada continua disponível.

## Onde cada requisito foi atendido

| Requisito | Onde conferir |
|---|---|
| Duas APIs de domínios diferentes | `src/extract.py` |
| Limite de taxa, retentativas e credenciais no ambiente | `src/http_client.py` e `src/config.py` |
| Código modular e type hints | `src/` |
| Desaninhamento SQL e cinco ou mais transformações | `sql/*_databricks.sql` (referência local: `sql/transform.sql`) |
| Schema, nulos, unicidade e intervalos | `src/databricks_quality.py` |
| Relatório JSON | `output/databricks/runs/<id>/quality_report.json` |
| Parquet, Snappy e partição temporal | `src/entrega_databricks.py` e `output/databricks/` |
| Execução ponta a ponta | `./run.sh` |
| Dependências fixadas | `requirements.txt` |

A [especificação original](desafio/FT03_Engenharia_PRJ01_Python.pdf) está em `desafio/`. O envio do link pelo formulário da atividade continua sendo uma etapa fora do pipeline.
