FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY libs ./libs
COPY apps/notification-service ./apps/notification-service
CMD ["npx", "tsx", "apps/notification-service/src/main.ts"]
