FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY libs ./libs
COPY apps/crm-analytics-service ./apps/crm-analytics-service
CMD ["npx", "tsx", "apps/crm-analytics-service/src/main.ts"]
