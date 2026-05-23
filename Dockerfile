# Use a imagem oficial do Node.js como base
FROM node:18-slim

# Crie o diretório de trabalho dentro do container
WORKDIR /app

# Copie o package.json e o package-lock.json (se existir)
COPY package*.json ./

# Instale as dependências
RUN npm install --production

# Copie o restante dos arquivos do projeto
COPY . .

# Exponha a porta que o servidor vai rodar
EXPOSE 3000

# Comando para iniciar a aplicação
CMD ["node", "server.js"]
