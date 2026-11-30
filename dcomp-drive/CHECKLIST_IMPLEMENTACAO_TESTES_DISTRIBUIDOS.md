# Checklist concluído — testes distribuídos

Escopo rastreado a partir de `SPEC_TESTES_DISTRIBUIDOS.md`. Status marcado somente após implementação e execução. Resultados detalhados em `RELATORIO_IMPLEMENTACAO_TESTES_DISTRIBUIDOS.md`.

## Comportamento e integração

- [x] Arquivo vazio e tamanhos nos limites do bloco; validar quantidade de blocos e bytes.
- [x] `rm`, listagem após remoção e erros de `rmdir` não vazio/movimentação para destino existente.
- [x] Escrita não visível antes de `FINISH_WRITE`; abort libera o caminho para retry.
- [x] Lease: conflito entre escritores e recuperação de escrita abandonada após expiração.
- [x] Escritas concorrentes no mesmo caminho e em caminhos distintos.
- [x] Escrita parcial e política estrita quando faltam destinos; reparo após entrada de novo nó.
- [x] AES-GCM com chave certa/errada e ausência de arquivo parcial após falha.
- [x] Corrupção em leitura, fallback para réplica válida e re-replicação.
- [x] Scrubber periódico detecta corrupção não lida, quarentena e reporte ao controlador.
- [x] Perda de todas as réplicas: falha explícita e remoção do destino parcial; teste também reinicia os nós.
- [x] PostgreSQL indisponível durante tentativa de escrita; erro, recuperação e retry.
- [x] Interrupção breve/reconexão do ZooKeeper e convergência do membership.
- [x] Corrida entre exclusão e re-replicação sem réplica órfã, coberta no teste in-process `test_file_deleted_during_copy_does_not_leave_a_replica`.

## Infraestrutura e estabilidade

- [x] Healthchecks de PostgreSQL, ZooKeeper, controlador e storage; o controlador standby é avaliado por liveness, não por listener RPC.
- [x] Carga concorrente e métricas p50/p95/erros registradas em propriedades JUnit.
- [x] Soak parametrizável implementado e executado por 10 s nesta validação (6 ciclos, zero falhas).
- [x] Isolamento/limpeza Compose: sem containers, volumes, redes ou imagens `dfs-it-*` remanescentes após a execução.

## Execução verificada

- [x] Testes unitários/in-process: `65 passed`; 58 ignorados por dependência/configuração de PostgreSQL e 2 testes distribuídos ignorados sem opt-in.
- [x] Testes Compose reais: `2 passed` (cenário integrado/resiliência + soak curto), executados com `RUN_DISTRIBUTED_TESTS=1`.
- [x] Relatório atualizado com comandos, resultados, skips e limitações.

## Conclusão

- [x] Implementação e execução dos testes previstos para este ambiente concluídas.
- [x] Checklist encerrado; limitações de escopo e duração estão documentadas no relatório, não como tarefas pendentes.
