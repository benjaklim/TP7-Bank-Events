# Imagen base oficial con Node 18
FROM node:18

# Crear directorio dentro del contenedor
WORKDIR /app

# Copiar package.json y package-lock.json primero (mejor cache)
COPY package*.json ./

# Instalar dependencias
RUN npm install

# Copiar el resto del código
COPY . .

# Puerto expuesto (no es necesario para servicios sin HTTP, pero es buena práctica)
EXPOSE 3002

# Comando para arrancar el servicio
CMD ["node", "orchestrator.js"]
