🏦 Projeto Desafio: Engenharia de Dados - Banco Vitória
Pipeline ETL orquestrado com Apache Airflow + PostgreSQL + Docker
Robusto, idempotente, escalável e 100% reprodutível. 

📋 Sumário
✅ Pré-requisitos
🚀 Instruções de Execução
🔄 Lógica da DAG
⚠️ Possíveis Erros & Soluções
📁 Estrutura do Projeto
🎯 Objetivo
✅ Pré-requisitos
Antes de começar, você precisa ter:

Docker Desktop instalado e rodando.
(Opcional) Python 3.10+ para desenvolvimento local ou testes adicionais.
💡 Tudo roda dentro de containers — não é necessário instalar PostgreSQL, Airflow ou bibliotecas manualmente! 

🚀 Instruções de Execução
Siga os passos abaixo para rodar o projeto em qualquer máquina:

1. Prepare os arquivos de entrada
Coloque os seguintes arquivos na raiz do projeto:

transacoes.csv → Dados de transações em CSV
banvic.sql → Script SQL para extração do banco OLTP

2. Suba o ambiente com Docker
No terminal, execute:
docker-compose up -d

Isso irá iniciar:

PostgreSQL (OLTP + Data Warehouse)
Apache Airflow (Web UI, Scheduler, Worker)
3. Acesse o Airflow
Abra seu navegador em:

🔗 http://localhost:8080 

Usuário: admin
Senha: admin

4. Ative e execute a DAG
Na interface do Airflow, localize a DAG chamada banvic_etl.
Clique no botão "Toggle" (ícone de play/pausa) para ativá-la.
(Opcional) Clique em "Trigger DAG" para executar manualmente.

5. Verifique os resultados
📂 Arquivos processados estarão em ./data/
🗃️ Dados carregados no Data Warehouse (PostgreSQL na porta 55433)
✅ Use psql ou seu cliente SQL favorito para consultar: 
docker exec -it desafio-banvic-db_fonte-1 psql -U data_engineer -d banvic
ou
psql -h localhost -p 55433 -U airflow -d airflow

6. Para encerrar
Quando terminar, pare os containers com:
docker-compose down

🔄 Lógica da DAG banvic_etl
A DAG foi projetada com boas práticas de engenharia de dados:

📥 Extrações (Paralelas e Idempotentes)
extract_csv: Lê transacoes.csv e salva cópia processada em ./data/.
extract_sql: Executa banvic.sql contra o banco OLTP e salva resultado em CSV.
Ambas verificam se o arquivo de saída já existe — evitando reprocessamento desnecessário.
📤 Carregamento (Dependente e Append-only)
load_warehouse: Só executa após ambas as extrações.
Faz append dos dados no Data Warehouse — preserva histórico.
♻️ Reprodutibilidade
Tudo é containerizado com Docker.
Basta rodar docker-compose up — ambiente idêntico em qualquer máquina.

🔄 Lógica da DAG banvic
A DAG foi projetada com boas práticas de engenharia de dados:

📥 Extrações (Paralelas e Idempotentes)
extract_csv: Lê transacoes.csv e salva cópia processada em ./data/.
extract_sql: Executa banvic.sql contra o banco OLTP e salva resultado em CSV.
Ambas verificam se o arquivo de saída já existe — evitando reprocessamento desnecessário.
📤 Carregamento (Dependente e Append-only)
load_warehouse: Só executa após ambas as extrações.
Faz append dos dados no Data Warehouse — preserva histórico.
⏰ Agendamento
Executa diariamente às 04:35.
Pode ser ajustado no código da DAG.
♻️ Reprodutibilidade
Tudo é containerizado com Docker.
Basta rodar docker-compose up — ambiente idêntico em qualquer máquina.


📁 Estrutura do Projeto
desafio-banvic/
├── .venv
├── dags/
│   └── banvic_pipeline.py         # Definição da DAG
├── data/                     # Saída dos dados extraídos (CSVs gerados)
├── docker-compose.yml        # Configuração dos serviços
├── transacoes.csv            # Arquivo de entrada (transações)
├── banvic.sql                # Script SQL de extração
└── README.md                 # Este arquivo

🎯 Objetivo do Projeto
Demonstrar competências em:

✅ Construção de pipelines ETL robustos
✅ Orquestração com Apache Airflow
✅ Modelagem de fluxos paralelos e dependentes
✅ Garantia de idempotência e reprocessamento seguro
✅ Containerização com Docker para entrega reprodutível
✅ Integração entre fontes heterogêneas (CSV + SQL)

