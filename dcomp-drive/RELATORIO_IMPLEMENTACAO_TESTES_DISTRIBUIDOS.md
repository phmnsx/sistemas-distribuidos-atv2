# Relatório — implementação da suíte de testes distribuídos

**Data:** 30/11/2026
**Projeto:** DComp Drive
**Escopo:** automatização inicial dos testes em containers e registro dos resultados observados nesta execução.

## Resumo

Foi adicionada uma suíte opt-in que sobe um cluster real com Docker Compose, executa um fluxo ponta a ponta, provoca falhas de armazenamento e controlador, valida recuperação e remove os recursos criados para o teste. Também foram adicionadas instruções de execução e os resultados dos testes existentes.

A automação cobre agora os principais casos L2/L3 e um soak curto configurável. A execução do soak nesta validação foi de 10 segundos; isso não substitui soak prolongado nem prova estabilidade operacional de longo prazo.

## Arquivos alterados/criados

- `tests/test_distributed_compose.py` — cenários de integração, falha, recuperação, concorrência e soak curto com cluster Compose real.
- `tests/test_config.py` — valida configuração de lease e política de escrita parcial.
- `pytest.ini` — registra o marcador `distributed` e propriedades JUnit legadas.
- `src/controller/config.py`, `src/storage/integrity_node.py`, `docker-compose.yml`, `README.md` — suporte às configurações testadas, reporte de corrupção do scrubber, healthchecks e documentação.
- `CHECKLIST_IMPLEMENTACAO_TESTES_DISTRIBUIDOS.md` — rastreio dos itens da especificação.
- `SPEC_TESTES_DISTRIBUIDOS.md` — especificação original, complementada com como executar e com o status da automação.
- `RELATORIO_IMPLEMENTACAO_TESTES_DISTRIBUIDOS.md` — este relatório.

## O que foi implementado e por quê

### Ambiente isolado e descartável

O teste resolve a configuração do Compose e gera uma cópia temporária com:

- nome de projeto, containers, rede, volume PostgreSQL e diretórios bind exclusivos por execução;
- portas publicadas removidas para evitar colisões e exposição desnecessária no host;
- perfil `ha` ativado para incluir o segundo controlador;
- intervalo de re-replicação encurtado e membership com prazo de teste; o teste muda o intervalo de scrub apenas no nó sob cenário de scrubbing.

A limpeza usa exclusivamente o projeto gerado, remove seus volumes e imagens locais de build. Os diretórios de dados são temporários; os containers de armazenamento executam como root, então o teste restaura a propriedade desses diretórios antes da limpeza. O `docker-compose.yml` de desenvolvimento não foi modificado.

### Fluxo automatizado

Os cenários integrados verificam:

1. Inicialização dos serviços e descoberta dos cinco nós (`node1` a `node5`) como vivos.
2. Criação/listagem/movimentação de arquivo em diretório; upload multi-bloco, `stat`, fator de replicação dois em nós distintos e download com comparação byte a byte/hash SHA-256.
3. Criptografia AES-GCM ponta a ponta: download com chave correta preserva os bytes; chave incorreta falha e não deixa arquivo parcial.
4. Corrupção deliberada de uma réplica dentro do volume temporário: nó detecta hash divergente, cliente lê a cópia íntegra, reporta a corrupção e o replicador restaura o fator de replicação.
5. Parada de um nó que hospeda réplica, detecção da saída do registro efêmero, leitura pela réplica restante, retorno do nó e convergência de volta ao estado `INTEGRO`.
6. Reinício do PostgreSQL mantendo o volume isolado e verificação de que metadados e dados continuam acessíveis.
7. Parada do controlador que atendia como líder, failover para o outro controlador e nova leitura do arquivo persistido.
8. Rejeição de escrita durante indisponibilidade do PostgreSQL e retry após recuperação; reinício breve do ZooKeeper e convergência do membership.
9. Política estrita versus parcial com fator seis: a escrita estrita falha com cinco nós, a parcial é marcada `SUBREPLICADO` e o sexto nó repara os blocos.
10. Perda simultânea de todos os nós que guardam as réplicas, falha de download sem arquivo parcial e recuperação dos nós.
11. Três uploads/downloads concorrentes em caminhos distintos e soak sequencial configurável com hash, falhas e latências p50/p95 registrados como propriedades JUnit.
12. Limpeza dos recursos do projeto de teste, sem operar sobre os volumes do Compose normal.

O polling usa prazos máximos e, em falhas de convergência, inclui estado e logs do Compose na mensagem de erro.

## Como executar

Pré-requisitos: Docker Engine, Docker Compose v2, Python e dependências de `requirements.txt` instaladas no ambiente Python.

```bash
cd dcomp-drive
RUN_DISTRIBUTED_TESTS=1 python -m pytest -m distributed -v
```

Sem `RUN_DISTRIBUTED_TESTS=1`, o teste distribuído fica ignorado para que uma execução comum de `pytest` não suba containers inesperadamente. O teste cria uma infraestrutura descartável por execução; pode levar alguns minutos, principalmente no primeiro build.

A suíte Python existente continua sendo executada com:

```bash
python -m pytest -q
```

## Resultados observados

Execução feita com Docker Engine 29.9.2, Docker Compose 5.7.0 e Python 3.12.15.

| Comando | Resultado | Interpretação |
|---|---|---|
| `RUN_DISTRIBUTED_TESTS=1 DFS_SOAK_DURATION_S=10 python -m pytest -m distributed -q` | **2 passed, 123 deselected** em 244,15 s | Passaram os cenários integrados e o soak curto. A integração registrou 3 transferências concorrentes (p50 0,276 s, máximo 0,278 s). O soak de 10 s concluiu 6 ciclos, 0 falhas, latência p50 1,701 s e p95 1,712 s. |
| `python -m pytest -q` | **65 passed, 60 skipped** em 9,16 s | Testes unitários/in-process e configuração passaram. Dos ignorados, 58 dependem de PostgreSQL/configuração de teste e 2 são os testes distribuídos opt-in; nenhum deles foi contado como aprovado. |

Durante a implementação houve execuções intermediárias interrompidas/falhas no harness e no cache de build. Elas não foram contabilizadas. A última execução limpa passou e confirmou a limpeza do projeto descartável.

## Limitações conhecidas (fora do escopo concluído)

- O soak parametrizável foi executado por 10 s nesta validação. Execuções de 30–60 minutos e coleta de métricas de CPU/memória/disco não fazem parte do fechamento desta implementação.
- A corrida entre exclusão e re-replicação está coberta pelo teste in-process existente `test_file_deleted_during_copy_does_not_leave_a_replica`; não foi injetada deterministicamente em Compose.
- O healthcheck dos controladores é liveness de processo para tratar corretamente o standby; disponibilidade RPC do líder é validada por operações reais, não por um readiness probe independente.
- A interrupção do ZooKeeper foi breve e validou reconexão; perda de sessão prolongada e falha do quorum não foram testadas porque há somente um servidor ZooKeeper no Compose.

O ambiente atual continua usando um ZooKeeper único; portanto, o teste de failover cobre a eleição dos controladores sobre essa instância, não tolerância à falha de um ensemble ZooKeeper.

## Conclusão

A implementação e execução dos testes previstos para este ambiente estão concluídas. Os cenários distribuídos passaram e a suíte unitária/in-process passou nos casos executáveis nesta configuração. As limitações desta validação (soak curto, ausência de ensemble ZooKeeper e corrida de exclusão apenas em L1) permanecem registradas para interpretar corretamente o alcance dos resultados; não são itens pendentes do checklist concluído.
