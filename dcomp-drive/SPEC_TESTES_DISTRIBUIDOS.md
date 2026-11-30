# Especificação de testes distribuídos — DComp Drive

## 1. Objetivo

Definir testes que validem (1) a infraestrutura real em containers e (2) o comportamento integrado entre cliente, controlador, ZooKeeper, PostgreSQL e nós de armazenamento. A suíte deve encontrar falhas de comunicação, descoberta, persistência, replicação e recuperação que os testes unitários/in-process não detectam.

Este documento especifica o que testar e como considerar o resultado aprovado; não adiciona ainda scripts ou automação.

## 2. Escopo e arquitetura observada

Componentes descritos pelo repositório:

- **Cliente/CLI:** divide arquivos em blocos, calcula SHA-256 e pode cifrar com AES-GCM.
- **Controlador:** RPC ZeroMQ, operações de metadados e coordenação no PostgreSQL; eleição de líder e registro de nós via ZooKeeper.
- **Nós de armazenamento:** RPC ZeroMQ, gravação/leitura de blocos, cópia entre nós, hash e scrubber.
- **PostgreSQL:** metadados, leases, réplicas pendentes/confirmadas e itens para coleta de lixo.
- **ZooKeeper:** registro efêmero de nós e eleição do controlador.
- **Docker Compose:** ambiente local com 1 ZooKeeper, 1 PostgreSQL, 1 controlador ativo e 5 nós; `--profile ha` adiciona um segundo controlador.

Os testes existentes incluem unitários e testes de integração em processo. `test_end_to_end.py` sobe controlador e nós como threads locais, usando banco de testes e registry falso; `test_replication.py` também cobre cenários com doubles e alguns fluxos integrados. Isso não substitui a validação dos containers, das redes Docker, do ZooKeeper/PostgreSQL reais ou da eleição real.

## 3. Pré-condições e segurança dos dados

1. Executar em um ambiente **descartável e isolado**: usar um nome de projeto Compose exclusivo (por exemplo, `-p dfs-test-<id>`) e portas livres ou uma cópia isolada do compose.
2. Nunca usar `docker compose down -v`, apagar diretórios `data/`, `zoo/` ou volumes persistentes de um ambiente compartilhado/de desenvolvimento como parte automática da suíte.
3. Gerar arquivos de teste em diretório temporário, com identificador único por execução; não reutilizar caminhos remotos preexistentes.
4. Na limpeza, remover somente os containers, redes e volumes identificados como pertencentes ao projeto isolado da execução. Preservar volumes `app_*` ou equivalentes externos.
5. Não registrar chaves AES, senhas ou conteúdo dos arquivos nos logs/relatórios.
6. Para injetar falhas, preferir `docker stop/start` no serviço de teste. Corrupção deve ocorrer apenas em bloco criado pela execução e em volume descartável.

## 4. Níveis da suíte

| Nível | Ambiente | Propósito | Bloqueia release? |
|---|---|---|---|
| L0 — unitário | pytest, doubles | Lógica de placement, handlers, hash e estados | Sim |
| L1 — integração local | pytest, processos/threads locais + PostgreSQL | Contratos entre componentes sem rede Docker completa | Sim |
| L2 — integração em containers | Compose real, rede/serviços reais | Startup, descoberta, operações ponta a ponta e persistência | Sim |
| L3 — resiliência | Compose descartável + falhas induzidas | Falha/recuperação de nó, líder e dependências | Sim para release com HA; documentar limitações sem HA |
| L4 — carga/soak | Compose isolado, carga sustentada | Tendências de erro, latência, recursos e estabilidade | Conforme objetivo da execução |

Os testes L2/L3 devem usar polling com prazo máximo e diagnóstico final, não `sleep` fixo como única sincronização. Cada timeout deve falhar claramente e guardar `docker compose ps`, health/status e logs relevantes.

## 5. Critérios gerais de aprovação

- Todos os serviços esperados estão em execução; dependências críticas estão prontas, não apenas com container iniciado.
- Controlador ativo e nós aparecem no `status` como disponíveis, com endereço e discos coerentes.
- Para cada bloco confirmado, as réplicas estão em nós distintos e o estado observado corresponde ao fator configurado ou é explicitamente `SUBREPLICADO` quando a política permite escrita parcial.
- Um `put` só torna o arquivo visível após `FINISH_WRITE`; `get` restitui bytes idênticos e hash SHA-256 igual ao original.
- Após falha recuperável, o sistema volta ao estado íntegro dentro dos limites definidos pelo teste e sem duplicar réplicas lógicas ou perder metadados.
- Após falha não recuperável (por exemplo, todas as réplicas indisponíveis), a operação falha de forma explícita, sem produzir arquivo local parcial apresentado como válido.
- Nenhum cenário altera dados fora do ambiente isolado.

Definir os prazos com base nos intervalos da execução. Nos valores atuais do Compose, `SUSPECT_AFTER_S=86400` e `DEAD_AFTER_S=172800` tornam o teste de detecção por heartbeat impraticável. Os testes de falha devem usar uma configuração curta **no ambiente descartável**, ou provocar remoção do registro efêmero quando o cenário validar remoção do ZooKeeper. Não reduzir esses limites no ambiente persistente.

## 6. Testes de infraestrutura em containers (L2)

### INF-01 — Inicialização limpa e prontidão

**Preparação:** subir o projeto isolado com os serviços padrão.

**Verificar:**
- `docker compose ps` mostra PostgreSQL, ZooKeeper, controlador e cinco nós ativos.
- PostgreSQL aceita conexão e responde `pg_isready`; o schema e a raiz de metadados existem.
- ZooKeeper aceita conexão de cliente e mantém a sessão.
- Controlador responde a `PING`/`STATUS` pelo endpoint RPC.
- Cada nó tem processo ativo, porta RPC acessível, diretório de dados gravável e registro no ZooKeeper.
- Após a convergência, `status` lista os cinco nós como `ALIVE` com endereços alcançáveis.

**Aprovação:** todos os componentes ficam prontos no prazo configurado; nenhum depende de reinício manual para descobrir dependências.

### INF-02 — Rede interna e conectividade RPC

Validar a comunicação **container a container** entre controlador, PostgreSQL, ZooKeeper e nós, usando DNS/nomes de serviço da rede Compose. Confirmar RPC do controlador e RPC de armazenamento a partir de outro container cliente de teste.

**Aprovação:** resolução DNS, portas e protocolo respondem sem depender de `localhost` ou de portas publicadas no host.

### INF-03 — Reinício individual de serviços sem apagar estado

Gravar um arquivo de teste, reiniciar PostgreSQL, um nó e o controlador (um de cada vez), sem remover volumes.

**Verificar:**
- PostgreSQL conserva metadados após reinício.
- Nó conserva blocos e metadados de integridade no diretório montado.
- Controlador reconecta ao PostgreSQL/ZooKeeper e retoma o serviço.
- Nós existentes voltam a ser descobertos; consulta e download funcionam após convergência.

**Aprovação:** o arquivo é recuperado com bytes/hash iguais e as referências de réplica não são perdidas silenciosamente.

### INF-04 — Persistência após recriação de containers

Recriar containers mantendo volumes (sem `down -v`) e confirmar que os dados persistentes sobrevivem. Distinguir explicitamente persistência de banco e persistência de blocos.

**Aprovação:** metadados apontam para blocos que ainda existem; download íntegro funciona. Container novo com diretório vazio não pode ser considerado equivalente a um nó recuperado com dados persistentes.

### INF-05 — Isolamento e limpeza do ambiente de teste

Confirmar que o projeto de teste usa rede, containers, diretórios e volumes identificáveis próprios. Ao encerrar, remover apenas esses recursos e verificar que recursos preexistentes permanecem intactos.

**Aprovação:** a suíte não remove nem escreve em volumes persistentes externos ao projeto.

### INF-06 — Dependências indisponíveis durante o startup

Em execução isolada, iniciar controlador enquanto PostgreSQL ou ZooKeeper ainda não está pronto; observar tentativas de conexão e recuperação. Repetir reiniciando cada dependência após o sistema estar ativo.

**Aprovação:** o controlador não aceita tráfego como saudável antes de estar funcional; após a dependência retornar, recupera-se ou falha com diagnóstico acionável, sem estado parcialmente inicializado que exija limpeza manual.

## 7. Testes de comportamento integrado (L2)

### E2E-01 — Upload, metadados, replicação e download

Enviar arquivo determinístico maior que dois blocos (mais casos de arquivo vazio, menor que um bloco e exatamente no limite). Consultar `stat`/metadados, baixar e comparar os bytes e o SHA-256.

**Verificar:** quantidade/ordem/tamanho/hash dos blocos, fator de replicação, localização em nós distintos, estado `INTEGRO` e igualdade byte a byte do resultado.

### E2E-02 — Escrita atômica e lease

Interromper um upload entre alocação/gravação/commit e consultar o caminho; tentar uma segunda escrita no mesmo caminho durante lease e após expiração.

**Aprovação:** arquivo incompleto nunca é visível como completo; a escrita concorrente recebe erro consistente; aborto/expiração libera o caminho sem deixar réplicas confirmadas indevidas; nova tentativa termina corretamente.

### E2E-03 — Operações de diretório e ciclo de vida

Executar `mkdir`, `ls`, `mv`, `stat`, `rm`, `rmdir` usando CLI e RPC. Cobrir diretório inexistente, destino existente, diretório não vazio e caminho inválido.

**Aprovação:** metadados e respostas são coerentes, operações inválidas não removem/movem dados e a exclusão não deixa o arquivo visível. A limpeza física de blocos deve convergir conforme a implementação de coleta de lixo.

### E2E-04 — Replicação parcial por falta de nós

Com fator configurado maior que a quantidade disponível, testar as políticas de escrita parcial habilitada e estrita, em projetos Compose distintos/configurações controladas.

**Aprovação:** política parcial explicita `SUBREPLICADO`, mantém leitura possível e repara quando novos nós chegam; política estrita recusa a operação sem expor arquivo parcial.

### E2E-05 — Criptografia ponta a ponta

Gravar e baixar com a mesma chave; repetir com chave errada, sem chave e com dados cifrados corrompidos.

**Aprovação:** a chave correta reproduz os bytes originais; casos de chave inválida falham sem aceitar dados adulterados nem deixar destino parcial como válido. A chave não aparece em metadados/logs.

### E2E-06 — Concorrência de clientes

Executar uploads simultâneos para caminhos distintos e concorrentes para o mesmo caminho; misturar consultas `status`/`ls` durante a carga.

**Aprovação:** caminhos distintos completam sem mistura de blocos; apenas uma escrita conflitante vence ou o conflito é reportado; não há respostas cruzadas de RPC nem inconsistência de metadados.

## 8. Testes de falha e recuperação (L3)

### RES-01 — Nó indisponível antes da leitura

Gravar arquivo replicado, parar um nó que hospeda uma réplica e baixar o arquivo.

**Aprovação:** cliente ignora a réplica indisponível e recupera bytes/hash via outra réplica; `status` reflete a indisponibilidade em prazo de teste. Reiniciar o nó não deve criar cópias lógicas duplicadas.

### RES-02 — Detecção e re-replicação após queda de nó

Gravar arquivo; parar um nó hospedeiro; aguardar detecção e execução do replicador. Consultar `stat`/`status` e baixar novamente.

**Aprovação:** cada bloco afetado volta ao fator de replicação em nós elegíveis distintos; dados permanecem íntegros; falhas temporárias de cópia são limpas/reintentadas; o contador/estado de pendentes converge.

### RES-03 — Corrupção detectada na leitura

Corromper um bloco de uma réplica no volume isolado e fazer `get`.

**Aprovação:** nó recusa o bloco com erro de integridade, coloca-o em quarentena, cliente lê outra réplica e reporta a corrupção; metadados deixam de considerar a réplica corrompida; o replicador repõe a cópia.

### RES-04 — Scrubber periódico

Corromper arquivo de bloco sem fazer leitura e aguardar um ciclo de scrubber configurado curto na execução de teste.

**Aprovação:** scrubber detecta e move bloco/metadata para quarentena, registra evidência nos logs e a coordenação repara o fator de replicação. O teste deve verificar evento/estado, não apenas esperar pelo intervalo padrão de 300 segundos.

### RES-05 — Perda de todas as réplicas

Parar ou corromper todas as réplicas de um bloco.

**Aprovação:** download falha explicitamente, destino parcial é removido e o sistema sinaliza `SEM_REPLICA`/ausência de origem; não cria dados substitutos nem marca o arquivo como íntegro. Registrar como cenário de perda irrecuperável, não como falha do teste de recuperação.

### RES-06 — Falha do controlador ativo e eleição do reserva

Subir o perfil `ha`, confirmar dois controladores e identificar o líder. Derrubar o líder abruptamente. Aguardar eleição e tentar uma operação nova e uma leitura de arquivo já gravado.

**Aprovação:** exatamente um líder atende operações de escrita; reserva assume dentro do timeout; novo líder carrega nós já registrados no ZooKeeper e usa metadados persistidos; requisições em andamento podem falhar de forma explícita, mas retries não duplicam blocos/arquivos nem corrompem metadados. Ao reiniciar o antigo líder, não há split-brain.

### RES-07 — Perda/reconexão do ZooKeeper

Parar ZooKeeper em ambiente descartável e observar membership/eleição; restaurar serviço.

**Aprovação:** controlador não cria dois líderes nem aceita estado de membership enganoso; nós/controladores reconectam e membership converge. Especificar separadamente o comportamento esperado enquanto ZooKeeper está indisponível.

### RES-08 — PostgreSQL indisponível

Interromper PostgreSQL durante consulta e durante operações de escrita, depois restaurá-lo.

**Aprovação:** operações afetadas retornam erro/timeout explícito; nenhuma gravação incompleta é reportada como sucesso; após retorno, conexões e serviço recuperam sem reinício manual ou com requisito de reinício documentado. Metadados transacionais não ficam parcialmente aplicados.

### RES-09 — Corrida entre exclusão e re-replicação

Excluir um arquivo durante cópia de reparo. Após a operação, conferir metadados, destino e itens de coleta de lixo.

**Aprovação:** cópia órfã não fica registrada como réplica de arquivo removido; blocos restantes são elegíveis para GC; nenhuma referência aponta para conteúdo inexistente.

## 9. Carga, estabilidade e observabilidade (L4)

Executar uploads/downloads concorrentes, tamanhos variados e arquivos com múltiplos blocos por uma duração definida pelo executor. Em paralelo, coletar estado dos serviços, logs, reinícios, uso de CPU/memória/disco e latências.

Relatar pelo menos: duração, número de operações, sucessos/falhas/timeouts, bytes transferidos, latências p50/p95/p99, reinícios de containers, número de blocos sub-replicados e tempo de recuperação após falhas. O teste só pode declarar estabilidade para o período efetivamente concluído; interrupção antecipada não equivale a aprovação.

## 10. Evidências e relatório por caso

Para cada execução, guardar:

- ID do projeto Compose isolado, commit testado e configurações relevantes (sem segredos).
- Caso/etapa, horário, resultado, duração e critérios observados.
- `docker compose ps`, logs dos serviços afetados e saída de `status` antes/depois da falha.
- Caminhos remotos temporários, hashes calculados e número/identidade das réplicas.
- Falhas induzidas e procedimento de restauração/limpeza.

Classificar resultados como **PASS**, **FAIL**, **BLOCKED** (pré-condição faltante) ou **NOT RUN**. Não contar cenário não executado como aprovado.

## 11. Lacunas observadas para planejar a implementação

- Foram adicionados healthchecks para ZooKeeper, controladores e nós, e as dependências do Compose aguardam ZooKeeper saudável. O healthcheck dos controladores verifica liveness do processo (necessário para o standby); RPC do líder é validado pelo teste de integração.
- O Compose atual usa **um único ZooKeeper**. É adequado para validar integração básica, mas não testa tolerância a falha/maioria de um ensemble ZooKeeper.
- A suíte do perfil `ha` demonstra failover do controlador e leitura após a troca. Split-brain sob partição prolongada não é coberto.
- O `test_end_to_end.py` atual usa registry fake e serviços em threads no mesmo processo; cobre fluxos úteis, mas não valida DNS, rede, volumes ou reinício de containers.
- Os tempos de detecção do Compose (24h para suspeito e 48h para morto) impedem testes de detecção por timeout em duração normal sem configuração específica de teste.
- A especificação não presume que qualquer falha foi validada em produção. Requisitos de entrega/retry exatamente uma vez precisam de critérios explícitos e evidência própria.

## 12. Sequência mínima recomendada para CI

1. L0/L1: pytest existente usando schema de teste isolado.
2. L2: ambiente Compose descartável → prontidão → E2E-01, E2E-02, E2E-03 → reinício/persistência.
3. L3: job separado e descartável com tempos reduzidos → RES-01 a RES-06; RES-07/08 podem ser jobs independentes se o tempo/infra for limitante.
4. L4: execução agendada/manual; não bloquear CI curto, mas arquivar relatório e métricas.

A CI deve sempre encerrar os recursos do projeto isolado em bloco `finally`/`always`, sem remover volumes que não foram criados pela execução.

## 13. Automação disponível neste repositório

Foram implementados cenários Compose opt-in em `tests/test_distributed_compose.py`. Cobrem prontidão, descoberta dos cinco nós, operações de diretório e arquivos vazios/limites de bloco, abort/lease/concorrência, política estrita e parcial com entrada tardia de nó, AES-GCM, corrupção em leitura e pelo scrubber, falha de um e de todos os nós, indisponibilidade do PostgreSQL, reconexão breve do ZooKeeper, failover de controlador, concorrência de clientes e soak configurável. O teste in-process existente também cobre a corrida entre exclusão e re-replicação. Diretórios e volumes do Compose de teste são isolados por execução.

Execute em `dcomp-drive/` com Docker disponível e dependências Python instaladas:

```bash
RUN_DISTRIBUTED_TESTS=1 python -m pytest -m distributed -v
```

Sem essa variável, os dois casos distribuídos são ignorados em uma execução normal de pytest para não iniciar containers implicitamente. O soak aceita `DFS_SOAK_DURATION_S` (padrão 20 s); execuções longas devem ser agendadas. Os pontos ainda pendentes e resultados medidos estão em `CHECKLIST_IMPLEMENTACAO_TESTES_DISTRIBUIDOS.md` e `RELATORIO_IMPLEMENTACAO_TESTES_DISTRIBUIDOS.md`.
