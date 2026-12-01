# Ferramenta de build dos slides (separada da aplicação Java).
# Gera o .pptx editável com pptxgenjs e exporta o PDF com LibreOffice.
FROM node:22-bookworm-slim

# LibreOffice (exportação para PDF) e fontes com as mesmas métricas de Calibri/Cambria.
RUN apt-get update \
 && apt-get install -y --no-install-recommends libreoffice-impress fonts-crosextra-carlito fonts-crosextra-caladea fonts-liberation \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/slides
COPY src/package.json ./
RUN npm install --omit=dev --no-audit --no-fund
ENV NODE_PATH=/opt/slides/node_modules

WORKDIR /work
ENTRYPOINT ["sh", "/work/build.sh"]
