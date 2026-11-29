# Produção científica brasileira com Python e SQL

Desafio FT03 - Projeto 1, como prática após a **Trilha Engenharia de Dados POD TILLER**, disponibilizada pela Compass UOL na Udemy.

A ideia é olhar para os trabalhos ligados a instituições brasileiras: como a contagem muda por ano e onde aparecem as instituições, cidades e temas de pesquisa. Para isso, juntei dados do OpenAlex com os municípios do IBGE.

O fluxo principal usa Python para extrair e Databricks SQL para transformar e publicar. A primeira implementação com DuckDB continua disponível para referência. Os resultados de `RESULTADOS.md` são da entrega histórica, não de uma nova coleta.

**Autor: Pedro Palmieri.** Para explorar os resultados, comece por [Consumir a entrega publicada](#consumir-a-entrega-publicada). Para gerar outra entrega, siga [Como rodar](#como-rodar). Para verificar os resultados, consulte [Testes](#testes). O [guia passo a passo](GUIA_PASSO_A_PASSO.md) documenta a primeira versão, em DuckDB.

O [README das APIs](docs/apis/README.md) traz as chamadas, os JSONs esperados, o cruzamento entre as fontes e a diferença entre o que o desafio pediu e a escolha de salvar indicadores em Parquet.

A [apresentação do desafio](APRESENTACAO_DESAFIO.md) conta em primeira pessoa como o projeto foi resolvido: a ideia inicial, a coleta, os arquivos criados, os tratamentos, os problemas e os resultados.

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

Veja os números e a leitura dos resultados em [RESULTADOS.md](RESULTADOS.md).

## Consumir a entrega publicada

**Comece pelo [notebook da entrega no Databricks](https://dbc-2fdc9022-48a2.cloud.databricks.com/editor/notebooks/3005477027307132?o=7474652586679119).** No menu **Workspace**, ele fica na pasta pessoal de Pedro, em `fast-track-dados/entrega-267adc0cb454/01 - Conferir a entrega`. Selecione o SQL Warehouse e use **Run all**. As sete consultas são de leitura; não alteram o catálogo. A primeira mostra a série anual, a segunda confere os vínculos e a última lê o Parquet diretamente. O [arquivo SQL](sql/conferir_entrega.sql) permite ver as mesmas células no Git. Se o notebook não abrir, peça permissão de leitura no notebook e nos dados; não é necessário compartilhar credenciais.

Na mesma pasta do workspace fica `README.md`. No volume da entrega, em `arquivos/projeto/`, o arquivo `fast-track-dados-<commit>.zip` contém a versão do repositório usada para a apresentação, incluindo código, SQL, testes, documentação e resultados versionados. Não é preciso baixar esse ZIP para executar o notebook. Ele serve para consultar o código ou reproduzir o projeto fora do workspace. A coleta das APIs continua sendo iniciada pelo terminal, como descrito em [Como rodar](#como-rodar); não há job agendado.

**Não é preciso clonar o projeto, consultar o OpenAlex ou rodar o ETL para ler os resultados.** No workspace da entrega, abra **SQL Editor**, selecione o SQL Warehouse e clique em **Run**. Para navegar pelas colunas, use **Catalog → workspace → fast_track_run_267adc0cb454**. Quem só vai ler precisa de acesso ao workspace e ao warehouse (`CAN USE`), `USE CATALOG`, `USE SCHEMA` e `SELECT` nas tabelas. Para abrir arquivos diretamente, precisa também de `READ VOLUME` no respectivo volume. Ter acesso ao GitHub não concede acesso ao Databricks.

### Onde estão os dados

O [latest.json da entrega Databricks](output/databricks/latest.json) identifica a execução aprovada nesta cópia do projeto. Para outra execução, leia o campo `schema` antes de copiar as consultas. A existência de um schema no catálogo não significa que ele passou na auditoria.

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
git clone --branch feat/databricks-entrega https://github.com/pedropalmieri/fast-track-dados.git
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

### Histórico do piloto (não executar)

O piloto foi a primeira transformação de `production` no SQL Warehouse. Os scripts de comparação daquela época ficaram em `historico/duckdb/` apenas para leitura. Não fazem parte da execução nem da suíte de testes.

Este piloto histórico não publica novos Parquets. O fluxo completo descrito acima reaproveita o SQL validado e não altera as cinco views da entrega original.

**Passo a passo da execução conferida**

| Etapa | O que foi feito | Como conferir |
|---|---|---|
| 1. Coleta em Python | Busquei 100 trabalhos por ano (2023 a 2025), as instituições e os municípios. | Na pasta local da coleta, `manifest.json` registra a cobertura de cada ano e os hashes dos três JSONs. |
| 2. Recebimento no Databricks | Enviei os JSONs e o manifesto para um volume separado da entrega original. | No Catalog Explorer, abra `workspace` → `fast_track_piloto` → volume `brutos` → pasta `e33804f6cb6e`. |
| 3. Transformação em SQL | Abri autores e instituições, mantive as afiliações brasileiras e cruzei cidade e UF com o IBGE. | A tabela Delta `workspace.fast_track_piloto.production_e33804f6cb6e` tem uma linha por trabalho e instituição. |
| 4. Comparação com a referência | Usei os mesmos brutos nos dois motores e comparei as chaves e a geografia, não apenas o total de linhas. | O relatório local `data/pilotos/e33804f6cb6e/paridade.json` registrou 592 pares, 300 trabalhos, 209 instituições e zero linhas exclusivas de cada motor. |

Para conferir a contagem da etapa 3 no SQL Editor:

```sql
SELECT COUNT(*) AS pares, COUNT(DISTINCT work_id) AS trabalhos,
       COUNT(DISTINCT institution_id) AS instituicoes
FROM workspace.fast_track_piloto.production_e33804f6cb6e;
```

Os 592 pares pertencem à nova coleta. Os 591 pares de `workspace.fast_track_dados.production` continuam sendo a referência da entrega original. A tabela do piloto não substitui essa view, e o relatório local não é versionado.

**5. Calcular o resumo anual no piloto**

1. Para repetir o teste histórico no SQL Editor, abra [sql/annual_databricks.sql](sql/annual_databricks.sql), troque `{{schema}}.production` por `workspace.fast_track_piloto.production_e33804f6cb6e` e `{{raw}}` por `/Volumes/workspace/fast_track_piloto/brutos/e33804f6cb6e`. No fluxo principal esses parâmetros são preenchidos automaticamente.
2. O SQL conta cada trabalho uma vez antes de somar citações. Assim, se um artigo tiver duas instituições, suas citações não entram em dobro. Para acesso aberto, a média considera apenas trabalhos com a informação conhecida.
3. Para cada ano solicitado no manifesto, a consulta exige uma única entrada de cobertura, confere a quantidade baixada com a de trabalhos distintos e lê o total do filtro no OpenAlex. O crescimento nacional usa esse total, não o tamanho da página coletada.
4. Comparei as dez colunas retornadas com a tabela `annual` do DuckDB nos mesmos brutos. As três linhas coincidiram. Estes são os números **do piloto**, não os da entrega histórica:

| Ano | Total do filtro OpenAlex | Trabalhos coletados | Em acesso aberto | Citações na coleta |
|---|---:|---:|---:|---:|
| 2023 | 300.048 | 100 | 92 | 11.045 |
| 2024 | 312.329 | 100 | 93 | 10.966 |
| 2025 | 300.671 | 100 | 93 | 6.547 |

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
