# Base de Node
FROM node:18

# Directorio dentro del contenedor
WORKDIR /app

# Copiamos solo package.json primero (caché eficiente)
COPY package*.json ./

# Instalar dependencias
RUN npm install

# Copiar el resto del código
COPY . .

# Exponer puerto WebSocket
EXPOSE 4000

# Comando de ejecución
CMD ["node", "gateway.js"]
