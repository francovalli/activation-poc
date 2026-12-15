FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY libs ./libs
COPY apps/activation-api ./apps/activation-api
CMD ["npx", "tsx", "apps/activation-api/src/main.ts"]
