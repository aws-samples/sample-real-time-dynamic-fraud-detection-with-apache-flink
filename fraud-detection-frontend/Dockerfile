# Multi-stage build for React app
FROM --platform=linux/amd64 node:18-alpine as build

WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies (including dev dependencies for build)
RUN npm ci --legacy-peer-deps

# Copy source code
COPY . .

# Build the app
RUN npm run build

# Production stage
FROM --platform=linux/amd64 nginx:alpine

# Install envsubst for environment variable substitution
RUN apk add --no-cache gettext

# Copy build files to nginx
COPY --from=build /app/build /usr/share/nginx/html

# Copy nginx config template
COPY nginx.conf /etc/nginx/nginx.conf.template

# Create startup script that substitutes env vars
RUN echo '#!/bin/sh' > /docker-entrypoint.sh && \
    echo 'envsubst "\$API_URL" < /etc/nginx/nginx.conf.template > /etc/nginx/nginx.conf' >> /docker-entrypoint.sh && \
    echo 'exec nginx -g "daemon off;"' >> /docker-entrypoint.sh && \
    chmod +x /docker-entrypoint.sh

# Expose port
EXPOSE 3000

# Default API_URL (can be overridden at runtime)
ENV API_URL=http://localhost:8082

CMD ["/docker-entrypoint.sh"]
# Force rebuild v2 - fixed nginx proxy config
