FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY libs ./libs
COPY apps/billing-service ./apps/billing-service
CMD ["npx", "tsx", "apps/billing-service/src/main.ts"]
