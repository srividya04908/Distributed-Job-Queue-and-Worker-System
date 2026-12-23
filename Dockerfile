FROM node:22-alpine

WORKDIR /app

COPY package.json ./
RUN npm install --omit=dev --no-audit --no-fund pg@^8.13.1 && node -e "import('pg').then(() => console.log('pg ready'))"

COPY sql ./sql
COPY public ./public
COPY src ./src
COPY scripts ./scripts

ENV NODE_ENV=production
ENV API_HOST=0.0.0.0
ENV API_PORT=3000

EXPOSE 3000

CMD ["node", "--disable-warning=ExperimentalWarning", "src/cli/api.js"]
