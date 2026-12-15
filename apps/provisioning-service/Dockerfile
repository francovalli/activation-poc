FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY libs ./libs
COPY apps/provisioning-service ./apps/provisioning-service
CMD ["npx", "tsx", "apps/provisioning-service/src/main.ts"]
