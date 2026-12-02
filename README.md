# 🚀 Pipeline de Engenharia de Dados em Arquitetura Medallion no Databricks para Modelagem de Grafos (OpenAlex)

> **Trabalho de Conclusão de Curso (TCC)**  
> **Curso:** Bacharelado em Ciência da Computação  
> **Instituição:** Escola Politécnica e de Artes — Pontifícia Universidade Católica de Goiás (PUC Goiás)  
> **Autor:** Diego de Paula Silva  
> **Orientador:** Prof. Me. Daniel Corrêa da Silva  

[![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-E25A1C?logo=databricks&logoColor=white)](https://databricks.com)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5%2B-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20Storage-00ADD8?logo=delta&logoColor=white)](https://delta.io)
[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://python.org)
[![OpenAlex](https://img.shields.io/badge/Dataset-OpenAlex%20API-4B0082)](https://openalex.org)

---

## 📌 1. Visão Geral do Projeto

A extração de conhecimento a partir de grandes acervos bibliométricos é fundamental para compreender a evolução da ciência e os padrões de colaboração acadêmica. O **OpenAlex** é um dos maiores catálogos mundiais de acesso aberto, indexando mais de **318 milhões de produções científicas**. Contudo, os dados brutos são fornecidos em arquivos **JSON semiestruturados e altamente aninhados** (árvores complexas de listas e dicionários).

### O Desafio de Engenharia de Dados:
A realização de consultas analíticas e a construção de redes relacionais de grafos (ex: *"encontrar todos os coautores de um pesquisador"*) diretamente sobre arquivos JSON semiestruturados acarreta:
* **Gargalo severo de I/O:** Necessidade de desserializar arquivos inteiros linha por linha na memória RAM;
* **Fricção Estrutural:** Risco constante de estouro de memória (*Out-Of-Memory - OOM*) ao quebrar matrizes aninhadas em tempo de consulta;
* **Latência Elevada na Camada Bruta:** Consultas analíticas diretas sobre JSONL bruto exigem varredura integral de árvores aninhadas (**8,08 s** no benchmark oficial com 100 mil obras), penalizando aplicações web interativas.

### A Solução Implementada:
Este projeto implementa um pipeline escalável sob a **Arquitetura Medallion** no ecossistema de nuvem do **Databricks** (Apache Spark e Delta Lake / Unity Catalog), convertendo dados brutos do OpenAlex em **estruturas colunares otimizadas de Vértices e Arestas** (Camada Ouro) prontas para o consumo analítico de grafos.

---

## 🏗️ 2. Arquitetura do Pipeline (Medallion Architecture)

O pipeline foi projetado em camadas de refinamento incremental para desacoplar a ingestão da lógica analítica:

```mermaid
flowchart TD
    API[API REST OpenAlex\nTema: Artificial Intelligence] -->|Micro-lotes JSON Lines\nPaginação via Cursor| Vol[(Unity Catalog Volume\n/raw_openalex)]
    
    subgraph Camada Bronze [Camada Bronze: Ingestão Imutável]
        Vol -->|spark.read.json| BronzeTable[(Delta Table:\nbronze_openalex)]
        Audit[Metadados de Governança:\ningestion_timestamp & source_system] -.-> BronzeTable
    end
    
    subgraph Camada Prata [Camada Prata: Desaninhamento Relacional]
        BronzeTable -->|explode authorships| PrataAutores[(Delta Table:\nsilver_authors_flattened)]
        BronzeTable -->|explode referenced_works| PrataCitacoes[(Delta Table:\nsilver_citations_flattened)]
    end
    
    subgraph Camada Ouro [Camada Ouro: Modelagem de Grafos]
        BronzeTable -->|Deduplicação de Obras| GoldVertices[(Delta Table:\ngold_vertices)]
        PrataAutores -->|Deduplicação de Autores| GoldVertices
        
        PrataAutores -->|Agrupamento & Frequência| GoldArestas[(Delta Table:\ngold_arestas)]
        PrataCitacoes -->|Agrupamento & Frequência| GoldArestas
    end
    
    subgraph Camada de Consumo [Consumo Analítico & Web]
        GoldVertices --> Analytics[Análise de Centralidade & Hubs]
        GoldArestas --> Analytics
        Analytics --> WebVis[Visualizador Web Interativo\nVis.js / ForceAtlas2]
        Analytics --> GephiExport[Exportação Gephi\n.gexf format]
    end
    
    classDef bronze fill:#b45309,stroke:#fff,color:#fff;
    classDef silver fill:#475569,stroke:#fff,color:#fff;
    classDef gold fill:#ca8a04,stroke:#fff,color:#fff;
    classDef api fill:#6d28d9,stroke:#fff,color:#fff;
    classDef consumer fill:#0284c7,stroke:#fff,color:#fff;
    
    class API api;
    class Vol,BronzeTable bronze;
    class PrataAutores,PrataCitacoes silver;
    class GoldVertices,GoldArestas gold;
    class Analytics,WebVis,GephiExport consumer;
```

---

## 📊 3. Resultados Experimentais e Benchmarks

O snapshot oficial do TCC foi validado contra uma carga de **100.000 registros brutos** de artigos científicos de Inteligência Artificial (20 micro-lotes de 5.000 registros em `748,9 s`), consolidados após deduplicação em **`91.866` trabalhos únicos** e **`192.136` autores** (**`284.002` vértices** e **`2.319.819` arestas**, com `6/6` asserções `PASSED` em `gold_auditoria_qualidade`):

| Métrica Avaliada | Camada Bronze (JSON Bruto) | Camada Ouro (Delta / Grafos) | Impacto / Ganho |
| :--- | :---: | :---: | :---: |
| **Tempo de Execução (Latência)** | **8,08 s** | **1,23 s** | **6,58x mais rápido (-84,8%)** |
| **Integridade dos Resultados** | 106 coautores | 106 coautores | **100% de paridade e precisão** |
| **Mecanismo de Acesso** | Varredura de árvore JSON (*exists*) | Junção Colunar Indexada (*JOIN* + *Z-Order*) | Poda drástica de I/O (*Data Skipping*) |
| **Vazão Média de Ingestão** | **133,5 reg/s** (`115,7–152,9 reg/s` por lote) | — | 20 micro-lotes de 5.000 reg/lote em `748,9 s` |
| **Volumetria Consolidada** | 100.000 registros brutos | **284.002 vértices / 2.319.819 arestas** | 91.866 obras únicas e 192.136 autores |

> **Conclusão Técnica:** A transferência da complexidade computacional para a etapa de engenharia (persistência em Delta Lake colunar com `ZORDER BY`) reduziu o tempo de recuperação estrutural em **84,8%** (`6,58x` mais rápido), mantendo 100% de paridade analítica para consultas de coautoria.

---

## 🔬 4. Estrutura dos Notebooks do Repositório

O fluxo de processamento está modularizado em notebooks sequenciais encadeados em Directed Acyclic Graph (DAG):

| Notebook | Camada | Descrição Técnica |
| :--- | :---: | :--- |
| [`00_exploracao_amostra.ipynb`](./00_exploracao_amostra.ipynb) | Laboratório | Inspeção da API REST do OpenAlex, teste de schema e definição de parâmetros de extração. |
| [`01_ingestao_bronze.ipynb`](./01_ingestao_bronze.ipynb) | **Bronze** | Extração parametrizada via `dbutils.widgets` (`incremental` ou `full`) em micro-lotes de 5k registros (`133,5 reg/s`), credenciais via Secrets/Env/Widget (zero chaves no código), expurgo do índice invertido, gravação em Volume Unity Catalog (`/Volumes/.../bronze_volume/raw_openalex`), checkpoint de cursor (`bronze_ingestao_checkpoint`) e consolidação idempotente via Delta `MERGE` em `bronze_openalex`. |
| [`02_transformacao_prata_autores.ipynb`](./02_transformacao_prata_autores.ipynb) | **Prata** | Desaninhamento da matriz hierárquica `authorships` via `explode()`, tipagem (`work_id`, `author_id`, `author_name`, `author_position`), deduplicação e gravação na tabela `silver_authors_flattened`. |
| [`02_transformacao_prata_citacoes.ipynb`](./02_transformacao_prata_citacoes.ipynb) | **Prata** | Desaninhamento do array `referenced_works`, expurgo de nulos e gravação na tabela relacional `silver_citations_flattened`. |
| [`03_transformacao_ouro.ipynb`](./03_transformacao_ouro.ipynb) | **Ouro** | Consolidação do modelo matemático de redes: geração de `gold_vertices` (`Trabalho` e `Autor`) e `gold_arestas` (`Autoria` e `Citação`) com cálculo de peso de adjacência e otimização física (`OPTIMIZE ... ZORDER BY`). |
| [`04_data_quality_ouro.ipynb`](./04_data_quality_ouro.ipynb) | **Qualidade** | Asserções automatizadas via PySpark/Spark SQL em 4 dimensões (nulidade, unicidade, integridade referencial via *Left Anti Join* e domínio/pesos positivos), persistindo os resultados na tabela Delta `gold_auditoria_qualidade`. |
| [`05_testes_performance_telemetria.ipynb`](./05_testes_performance_telemetria.ipynb) | **Telemetria** | Benchmark comparativo direto de latência de leitura (JSON Bruto na Camada Bronze com *fallback* para `bronze_openalex` vs. Grafo colunar na Camada Ouro), seleção de pesquisador-âncora com *fallback* Top-1 na Prata e geração de gráfico linear único. |
| [`06_analise_e_visualizacao_grafos.ipynb`](./06_analise_e_visualizacao_grafos.ipynb) | **Visualização** | Materialização da tabela Delta `gold_coautorias` ($Autor \leftrightarrow Autor$), extração dos *Top 200 hubs*, detecção de comunidades via Modularidade de Louvain (`louvain_communities`), renderização interativa em Vis.js (*ForceAtlas2*) e exportação `.gexf`. |

---

## 🕸️ 5. Visualização e Análise de Redes Complexas

A partir da Camada Ouro, é projetada na tabela `gold_coautorias` a rede de colaboração científica entre pesquisadores de Inteligência Artificial:
* **Detecção de Comunidades (Louvain):** Agrupamento automático dos polos de pesquisa com Modularidade de Louvain (`louvain_communities`).
* **Métricas Estruturais:** Cálculo de grau de centralidade (*Degree Centrality*) para mapear os *Top 200 hubs* mais colaborativos.
* **Explorador Interativo Web (Vis.js):** Interface com simulação de física de forças (*ForceAtlas2*), permitindo arrastar nós, aplicar zoom e inspecionar vizinhanças de coautoria em tempo real.
* **Exportação Gephi:** Disponibilização da rede no formato `.gexf` para auditoria e análises topológicas avançadas.

---

## ⚙️ 6. Como Executar no Databricks

### Pré-requisitos:
1. Workspace Databricks com suporte a **Unity Catalog** habilitado;
2. Cluster com **Databricks Runtime 13.3 LTS+** ou ambiente **Serverless Compute**;
3. Chave de API do OpenAlex configurada via **Databricks Secrets** (escopo `openalex`, chave `api_key`), variável de ambiente (`OPENALEX_API_KEY`) ou *widget* `openalex_api_key` em tempo de execução (opcional para modo público).

### Passo a Passo:
1. **Clonar o Repositório no Databricks:**
   * No menu lateral do Databricks, acesse **Workspace** $\rightarrow$ **Repos** (ou **Git Folders**).
   * Clique em **Add Repo** e insira a URL deste repositório:
     ```bash
     https://github.com/Diegosilva20/tcc-pipeline-openalex-databricks.git
     ```
2. **Executar a Esteira Sequencialmente:**
   * Execute o notebook `01_ingestao_bronze.ipynb` escolhendo nos *widgets* `modo_carga` (`incremental` para continuar do último cursor via Delta `MERGE`, ou `full` para carga completa limpa) e os parâmetros desejados;
   * Execute os notebooks `02_transformacao_prata_autores.ipynb` e `02_transformacao_prata_citacoes.ipynb`;
   * Execute o notebook `03_transformacao_ouro.ipynb` para estruturar e indexar (`ZORDER BY`) vértices e arestas;
   * Execute `04_data_quality_ouro.ipynb` e `05_testes_performance_telemetria.ipynb` para validar a qualidade (`gold_auditoria_qualidade`) e reproduzir o benchmark;
   * Execute `06_analise_e_visualizacao_grafos.ipynb` para persistir `gold_coautorias` e renderizar o grafo interativo na célula do notebook.

---

## 🎓 7. Contexto Acadêmico

Este projeto compõe o Trabalho de Conclusão de Curso em **Ciência da Computação** da **Pontifícia Universidade Católica de Goiás (PUC Goiás)** sob orientação do **Prof. Me. Daniel Corrêa da Silva**.

> **Estado de Referência:** Esta documentação reflete o *snapshot* oficial de **100.000 obras** fechado para entrega da monografia (`TCC - Final`). Novas alterações experimentais ou escalonamentos de volume ocorrerão após esta entrega.