FROM node:20-alpine
WORKDIR /app
COPY relay/package.json relay/
RUN cd relay && npm install --production
COPY index.html privacy.html accessibility.html ./
COPY pwa/ pwa/
COPY relay/server.js relay/
EXPOSE 8080
CMD ["node", "relay/server.js", "--static", "--port", "8080"]
