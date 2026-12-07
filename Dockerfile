FROM node:22-alpine
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm install --omit=dev --no-audit --no-fund
COPY . .
ENV NODE_ENV=production
ENV KAFKAJS_NO_PARTITIONER_WARNING=1
EXPOSE 8080
CMD ["node", "src/index.js"]
