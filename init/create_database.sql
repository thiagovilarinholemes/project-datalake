-- Acesse o docker do MySQL com o seguinte comando:
-- docker exec -it mysql-db mysql -u root -p

-- Cria o banco de dados "ecommerce" com o conjunto de caracteres utf8mb4 e a collation utf8mb4_unicode_ci.
CREATE DATABASE covid_korea_sul
CHARACTER SET utf8mb4
COLLATE utf8mb4_unicode_ci;

-- Conceder privilégios ao usuário 'admin' para o banco de dados "ecommerce".
GRANT ALL PRIVILEGES ON covid_korea_sul.* TO 'admin'@'%';
FLUSH PRIVILEGES;

-- Verifique se o banco de dados foi criado e se o usuário 'admin' possui os privilégios corretos:
SHOW DATABASES;
SHOW GRANTS FOR 'admin'@'%';