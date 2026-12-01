# Apresentação — Movie Event Monitor 2.0

Slides da apresentação acadêmica, separados do código da aplicação. Nada aqui é usado pelo build Java.

| Arquivo | Conteúdo |
|---|---|
| `dist/movie-event-monitor-2.pptx` | Apresentação editável (PowerPoint, Keynote ou Google Slides), com notas do apresentador |
| `dist/movie-event-monitor-2.pdf` | Versão para apresentar e compartilhar |
| `src/build.js` | **Fonte única** dos slides (pptxgenjs): textos, diagramas, notas |
| `src/apply_theme.js` | Grava as cores do tema no `.pptx` |
| `src/package.json`, `Dockerfile`, `build.sh` | Ferramentas de build (Node + LibreOffice) num container próprio |
| `assets/dashboard-sim-top.png` | Captura real do dashboard simulado (execução verificada em 01/12/2026), usada no slide de apoio 24 (plano B) |
| `RELATORIO-SLIDES.md` | Decisões visuais, divergências encontradas e pendências |

Estrutura: 18 slides principais + 6 slides de **apoio à defesa** (seção "Apoio à defesa", marcados no canto superior direito), para usar só se houver perguntas. Cada situação de interesse tem um slide de comportamento (regra e exemplo) e um de implementação (topologia); a S02 tem ainda um slide sobre a janela Hopping. A correspondência com as seções dos documentos 10 e 11 está no documento 10.

## Gerar o `.pptx` e o PDF

Só é preciso Docker. Na raiz do repositório:

```bash
docker build -t movie-monitor-slides presentation            # uma vez (instala Node, pptxgenjs e LibreOffice)
docker run --rm -v "$PWD/presentation:/work" movie-monitor-slides
```

Saída: `presentation/dist/movie-event-monitor-2.pptx` e `.pdf`. No Windows (PowerShell), use `${PWD}` no lugar de `$PWD`.

## Atualizar

**Recomendado: editar `src/build.js` e gerar de novo.** Assim o `.pptx` e o PDF continuam iguais e reproduzíveis.

- **Integrantes (slide 1):** procure `Integrantes: [preencher` em `build.js`.
- **Dados reais (slide 15):** procure `RESULTADOS PENDENTES`. Troque o título do bloco, cada `"pendente"` pelo valor do documento `docs/projeto-2/09-REAL-DATA-EXPERIMENT.md` e a frase `Preencher com o documento 09.` pela fonte. Atualize também as notas do slide 15 e a última frase do slide 17 (`Validação lógica ...`).
- **Falas:** ficam nas notas de cada slide (`add(..., notas)`), tiradas do documento 11.

**Alternativa:** editar o `.pptx` direto no PowerPoint, Keynote ou Google Slides. Todos os diagramas são formas nativas editáveis. Nesse caso a fonte deixa de corresponder ao arquivo; não volte a rodar o build sem passar as mudanças para `build.js`.

## Exportar o PDF sem Docker

No PowerPoint: Arquivo → Exportar → PDF. No Keynote: Arquivo → Exportar para → PDF. O PDF gerado pelo container usa a fonte Carlito, com as mesmas métricas da Calibri; no PowerPoint a fonte será a própria Calibri.

## Demonstração (slide 16)

Ver as notas do slide 16. Resumo da preparação: `sh scripts/reset-sim.sh`, subir só o processamento e o dashboard (`docker compose --profile sim up -d streams-sim dashboard-sim`), abrir http://localhost:8080 e, na hora da demo, iniciar o simulador (`docker compose --profile sim up -d simulator`). Ensaiar essa sequência antes: ela ainda não foi executada exatamente desta forma. Nunca resetar o ambiente real.
