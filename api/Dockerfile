# Imagen base de Node
FROM node:18

# Carpeta donde trabajará el contenedor
WORKDIR /app

# Copiar package.json y package-lock.json primero (para cache de dependencias)
COPY package*.json ./

# Instalar dependencias
RUN npm install

# Copiar el resto del código fuente
COPY . .

# Exponer el puerto donde corre la API Express
EXPOSE 3001

# Comando para iniciar el servidor
CMD ["node", "api.js"]
