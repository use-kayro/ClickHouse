# Passo 2d: a gravação só baixa o catálogo do CAS quando ele mudou

Corrige a lentidão crescente de toda gravação nos nós do pool compartilhado. Sem mudança de protocolo, setting, formato ou chave no S3. **Não apaga nada**: o catálogo segue crescendo.

| Campo | Valor |
|---|---|
| PR | rascunho, branch `kayro/cas-catalog-head` |
| Base | passo 2c (`e93546b`) |
| Imagem | pendente |
| Linear | DEP-689 |

## Causa

- Antes de cada append positivo no ref log, `CasRefLedger::commitRefChunk` baixava `cas/ref_catalog` inteiro para conferir se a linha da tabela seguia `Live`.
- O catálogo é um objeto só para o pool, com uma linha por tabela × nó. Desde os PRs #4 e #6 ninguém apaga a linha `Removing`: ele foi de ~152 KB (12/10) a 28 MB (31/12), +0,4 MB por dia no fim de dezembro.

## O que muda

- Cada tabela carregada guarda o ETag do catálogo em que foi lida `Live`. No append positivo, um `HEAD`: mesmo ETag, segue; senão baixa e confere como antes. A gravação numa tabela em `Removing` continua recusada.

## Medido antes (imagem `6dcd83ff…`)

- Produção, 30/12: 121.135 flushes do ref log no writer, 35.793 no reader-mdb e 7.780 no reader. O catálogo mudou 7.638 vezes (writer 3.819, reader 2.178, reader-mdb 1.641).
- Pelas partes gravadas em 30/12 das 8h às 14h, cada tabela relê só depois de uma mudança em qualquer nó: 75% a 78% menos downloads em cada nó, contando um append por parte (uma publicação faz dois).
- Laboratório (RustFS, 1 nó, 31/12), INSERT de uma parte: 21–30 ms com catálogo de 16–36 KB; 332 ms e 56 MB baixados com 28 MB.

## Testes

- `CASRefWriterNamespaceRemoval.PositiveAppendFetchesTheCatalogOnlyAfterItChanged` (novo): dois nós no mesmo pool; sem mudança, só `HEAD`; depois de CREATE ou DROP no outro nó, um `GET`.
- `CASRefWriterNamespaceRemoval.FailedCatalogHeadRefusesTheAppendAndKeepsTheLaneOpen` (novo): o `HEAD` falha, nada é gravado e a gravação seguinte passa.
- `CASRefWriterNamespaceRemoval.CachedPositiveWriterCannotAppendAfterRemovingIsPublished` (já existia): a tabela já foi vista `Live`, outro ator grava `Removing`, e o append é recusado.

**Compilado e testado em laboratório em 31/12/2026; o portão não fechou, não é candidata a produção.** Unidade do CAS: 1.948 de 1.948. Integração: 2 falhas em 72. `test_cas_gcs` falha também no binário de produção. `test_cas_keeper_part_manifest::test_reader_restart_reattaches_from_keeper` passa em produção (2/2) e falha com esta mudança (2/2): espera ver LIST na partida e não vê; causa não analisada. INSERT com lista de 28,5 MB: 552 ms para 35 ms; 57 MB lidos para 0,002 MB. Falta o portão completo do [README](README.md).

## Aceite

MB baixados por INSERT e tempo do `REPLACE PARTITION` antes e depois, em cada nó. Rollback: a imagem do passo 2c.

## O que não resolve

- O catálogo segue crescendo e ainda é baixado ao recuperar tabela, em CREATE e em DROP. O passo 3c acaba com ele.
- `CasHotKeys`, o cache das escritas do catálogo, tem teto de 16 MiB e está desligado desde que o objeto passou disso. Subir o teto ficou de fora: na sequência real de escritas dos três nós, a última foi do mesmo nó só em 42% a 56% dos casos, e errar custa um envio inteiro recusado (412).
- O upstream apagou essa leitura na 26.8 (`d0e2d1a80bd5`). Aqui não: o GC do Keeper não fecha a fila de uma tabela em `Removing`, que é o que eles usam para o risco que sobra.
