**Estado:** proposto (2026-12-28) · correção local implementada e testada; commit/push e validação hosted pendentes.
**Liga a:** ADR-010 (repositórios e imagens), ADR-035 (hardening e operações fail-closed).

## 1. Contexto

A run `52145372607` do Modbus falhou no job `image (pipelines)` com `manifest unknown` quando o smoke tentou
ler o digest acabado de publicar. Os testes e as outras imagens passaram. O push tinha terminado menos de um segundo
antes; uma inspeção posterior ao mesmo digest confirmou que o manifest existe no GHCR. A sequência é consistente com
uma janela de disponibilização/leitura do registo — esta é a hipótese suportada pelos timestamps e pelas duas leituras,
não uma prova única da causa. O smoke não chegou a executar um teste funcional.


## 2. Decisão

1. Adicionar `.github/ci/pull-with-retry.sh` para fazer `docker pull` da referência exata por digest, com 12 tentativas
   e espera de 5 s por omissão. Só erros transitórios de visibilidade/rede são retransmitidos; autenticação,
   autorização e outros erros permanentes falham imediatamente. A última tentativa continua a falhar o job.
2. Na `main`, puxar esse digest antes do smoke. O smoke passa a usar `--pull=never`: nos PRs usa a imagem carregada
   pelo build local e na `main` usa a imagem já puxada, sem uma segunda leitura escondida no registo.
3. Os testes comportamentais com `docker`/`sleep`/`chmod` falsos cobrem sucesso imediato, falhas transitórias
   seguidas de sucesso, falha persistente, DNS, rate-limit, EOF, `manifest not found`, `timeout`, `connection reset`,
   erro misto de autenticação, `denied`, erro genérico e 404 puro sem retry; verificam também argv, esperas,
   `PULL_ATTEMPTS` não numérico, configuração inválida e modo 0600 do log durante o pull.
   O teste corre no workflow, e o job de imagens tem um timeout global de 20 minutos.

## 3. Alternativas rejeitadas

- **Só repetir a run manualmente:** não remove a corrida e deixa a próxima publicação exposta à mesma falha.
- **Repetir qualquer erro:** pode mascarar autenticação/autorização e desperdiçar tempo sem tornar a CI mais fiável.
- **Criar a tag antes do smoke/scan:** violaria o fluxo build once → smoke → scan → tag e poderia publicar uma imagem
   ainda não verificada.

## 4. Verificação e consequências

Localmente, `bash .github/ci/tests/pull-with-retry-test.sh` passa, assim como `bash -n`, shellcheck e a leitura YAML do
workflow. Não foi feita uma nova publicação nem um rerun hosted; a CI real deve ainda provar o comportamento com o GHCR
e com `--pull=never`. Não há novos recursos OCI nem alteração na Oracle; o retry pode aumentar tempo de Actions e
pedidos ao GHCR em caminhos de falha.

## 5. Limites que a validação hosted tem de resolver

- Um 404 puro (`received unexpected HTTP status: 404 Not Found`) **não** é retransmitido neste momento: pode ser uma
   imagem realmente inexistente e não há prova local de que o GHCR apresenta a janela de visibilidade sempre assim.
   Fica fail-closed e com teste de regressão; só alargar as assinaturas se uma run hosted mostrar esse formato.
- Com `sbom: true` e `provenance: mode=max`, o digest publicado pode identificar um **índice OCI** com attestations,
   e não apenas o manifesto linux/arm64. Isso pode afetar `--pull=never` e a comparação `--prefer-index=false` do passo
   de tag. É um risco por verificar, não um defeito observado: a próxima run hosted tem de provar pull, smoke, scan e
   tag com o digest real. Se falhar, resolver explicitamente o manifesto da plataforma ou comparar digests de índice;
   não contornar com `--pull=always` nem com uma tag mutable.
- Não existe timeout por tentativa no `docker pull`; um pull pendurado consome o timeout global de 20 minutos do job e
   falha fechado. Um deadline por tentativa fica como follow-up opcional, não como alegada mitigação atual.
