# SteVe OCPP 1.6J — Simulador de carregadores

Projeto Python independente para testar a comunicação do CSMS SteVe com estações virtuais através de WebSocket e mensagens JSON OCPP 1.6. Não altera os arquivos Java, nem substitui um ensaio com hardware.

## 1. Pré-requisitos

- Windows 10/11, PowerShell, Python 3.11 ou superior.
- Docker Desktop e seu SteVe funcionando na porta 8180.
- Acesso administrativo ao painel.
- Para instalar a biblioteca `websockets`, acesso ao PyPI (ou pacote previamente disponível).

Endpoint padrão: `ws://localhost:8180/steve/websocket/CentralSystemService/SIM001`. O simulador adiciona o ID ao endpoint base e negocia `ocpp1.6`. Consulte o [README oficial do SteVe](https://github.com/steve-community/steve) caso sua versão ou configuração use outro contexto/porta.

## 2. Instalação no Windows

Extraia o ZIP. Abra o PowerShell na pasta extraída `steve-ocpp-simulator` (a que contém `simulator.py`).

```powershell
py -3 --version
py -3 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Não é preciso ativar o ambiente virtual nem modificar políticas de execução. Se `py` não estiver disponível, use `python` no lugar, conferindo a versão.

## 3. Iniciar o SteVe e cadastrar carregadores

Em outro terminal, abra a pasta do seu repositório SteVe:

```powershell
docker compose up -d
docker compose ps
docker compose logs -f app
```

Abra http://localhost:8180/steve/manager e verifique se o painel responde.

1. Abra **Data Management → Charge Points → Add** (nomes podem variar conforme a versão).
2. Cadastre ChargeBox ID **SIM001**, registro aceito, se a sua versão expuser essa opção.
3. Para testar múltiplos carregadores, cadastre **SIM002** e **SIM003**.
4. Em **Data Management → OCPP Tags → Add**, cadastre uma tag de teste **TEST123**, válida, não bloqueada e sem restrição que impeça o teste. Em testes paralelos, se sua configuração não aceitar transações simultâneas com a mesma tag, use IDs/tags separados e rode os testes individualmente.

Use IDs exclusivos de teste. Não utilize o ID de uma estação física já conectada. Este projeto registra sessões e energia fictícia no banco; execute apenas em base de desenvolvimento.

## 4. Executar estação virtual

No terminal do simulador:

```powershell
.\.venv\Scripts\python.exe simulator.py --ids SIM001
```

Para três estações, em um processo:

```powershell
.\.venv\Scripts\python.exe simulator.py --ids SIM001 SIM002 SIM003
```

Cada estação tem conexão, transação e medidor acumulado independentes, com um conector (ID 1). O terminal e o arquivo `ocpp.log` mostram TX (estação → servidor) e RX (servidor → estação), inclusive o ID de correlação das requisições.

Para verificar opções:

```powershell
.\.venv\Scripts\python.exe simulator.py --help
```

## 5. Testar comunicação bidirecional pelo painel SteVe

Mantenha o simulador aberto. Após BootNotification aceito, procure SIM001 no dashboard ou nas estações conectadas. Na área Operations, selecione OCPP 1.6, o carregador e:

1. **GetConfiguration** — consulte todas as chaves ou `NumberOfConnectors`. Esperado: conector = 1.
2. **ChangeConfiguration** — configure `MeterValueSampleInterval` com valor `3`. Esperado: Accepted (aplica ao próximo ciclo).
3. **RemoteStartTransaction** — connectorId = 1, idTag = TEST123; deixe o perfil de carga vazio. Esperado: Accepted, seguido de Preparing, Authorize, StartTransaction, Charging, MeterValues. Accepted confirma o recebimento do comando, não a autorização final; a tag precisa ser aceita pelo SteVe.
4. Aguarde pelo menos 10 segundos. Confirme que a sessão foi criada e a leitura em Wh aumenta. Procure Transactions e Meter Values no painel (nomes variam).
5. **RemoteStopTransaction** — selecione a sessão ou informe o transactionId retornado pelo SteVe. Esperado: Accepted, Finishing, StopTransaction, Available.
6. Confira se a sessão foi encerrada, o meterStop é maior que o meterStart, e a transação aparece no histórico.

Encerre todas as sessões antes de pressionar Ctrl+C. Não interrompa a sessão de teste no SteVe durante a medição por outros meios.

### Sessão automática (sem comandos manuais)

Pare a execução anterior antes de iniciar outra com o mesmo ID.

```powershell
.\.venv\Scripts\python.exe simulator.py --ids SIM001 --demo-tag TEST123 --demo-seconds 30 --power-kw 7.4
```

Simula uma única sessão local por estação; depois mantém o WebSocket aberto. A energia cresce de acordo com potência × tempo real decorrido. Ex.: 7,4 kW por 30 s ≈ 61,7 Wh. A unidade do medidor é Wh, não kWh. A diferença meterStop - meterStart representa a energia da sessão; o contador é acumulado durante a vida do processo.

## 6. Testes automatizados

### A. Testes locais (sem SteVe)

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

O servidor CSMS de teste inicia em porta aleatória e realmente troca frames WebSocket com o simulador. Cobre sessão remota, medidor crescente, tag recusada, tentativa duplicada, transação incorreta, configuração, comando não suportado, reconexão, estações simultâneas, demo local e relatório de integração. Não depende do Docker e não usa o banco SteVe. Não é uma suíte de conformidade OCPP.

### B. Teste de integração com o SteVe real (opcional, mas recomendado)

Somente execute com o SteVe local, SIM001 cadastrado e RFID TEST123 habilitado. Feche qualquer simulador que use o mesmo ID.

```powershell
.\.venv\Scripts\python.exe live_test.py --ids SIM001 --tag TEST123 --duration 15
```

Saída: APROVADO ou FALHOU, código de saída 0 ou 1 e `live-report.json` com verificações, transactionId, energia e requisições/respostas OCPP. O teste cria e encerra uma transação fictícia. Em caso de falha, pode deixar sessão aberta: confira o painel. Para provar a comunicação bidirecional iniciada pelo servidor, faça também o teste manual da seção 5.

Verifique a persistência no painel/DB: o relatório demonstra troca de mensagens, não consulta diretamente a MariaDB. Guarde o relatório, logs do app Docker, capturas do painel e identificação do commit/versão testada.

## 7. Diagnóstico

| Sintoma | Verificação |
|---|---|
| Connection refused | Docker ativo, app Up, porta 8180 publicada |
| HTTP 404 | URL e contexto /steve corretos |
| HTTP 401/403 | ChargeBox ID cadastrado e autenticação, se habilitada |
| BootNotification Pending/Rejected | Cadastro e status de registro no SteVe |
| RFID Invalid/Blocked/Expired | Validade e permissões da tag |
| Sem MeterValues | Sessão ativa, intervalo, logs TX/RX |
| Conexão encerra | Logs Docker e subprotocolo ocpp1.6 |
| Resultado de transação incerto | Verifique o ID/sessão no SteVe antes de reiniciar |

Se usar HTTPS/WSS com TLS válido, altere a URL base com `--url wss://dominio/steve/websocket/CentralSystemService`. Para teste local com HTTP Basic, o simulador possui `--username` e `--password`; use credenciais fictícias, pois argumentos podem aparecer no histórico e na listagem de processos. Não exponha a porta sem TLS/autenticação à internet. Logs e relatórios contêm tags e IDs: use informações de teste.

## 8. Escopo e limitações

- Implementação direta de frames CALL, CALLRESULT e CALLERROR, usando `websockets`; não depende da biblioteca Python ocpp.
- Estação → servidor: BootNotification, Heartbeat, StatusNotification, Authorize, StartTransaction, MeterValues, StopTransaction.
- Servidor → estação: GetConfiguration, ChangeConfiguration (HeartbeatInterval/MeterValueSampleInterval), RemoteStartTransaction, RemoteStopTransaction. Outras ações retornam NotImplemented; perfis de carga em RemoteStartTransaction são rejeitados.
- Retries de conexão com backoff. Transação e medidor mantidos enquanto o processo estiver vivo; energia simulada cresce inclusive durante falha temporária. Não há fila offline durável nem reenvio automático de transações de resultado incerto. Uma operação Start/Stop sem resposta bloqueia novas operações para evitar duplicidade; reconciliar manualmente antes de reiniciar. O reinício perde estado local. A demo não reinicia após perda de conexão; finalize remotamente se preciso.
- Não implementa OCPP integral, validação completa por JSON Schema, Smart Charging, Reset, firmware, reservas, segurança avançada, limites elétricos ou hardware. Mede energia fictícia com potência constante. Não comprova compatibilidade física ou certificação.
- O teste automático real usa o endpoint configurado e só deve ser disparado em ambiente autorizado. O comando de relatório não inclui autenticação Basic; use o simulador normal e os testes manuais se a instalação exigir esse recurso.

Referências: [SteVe](https://github.com/steve-community/steve), [Open Charge Alliance](https://openchargealliance.org/protocols/open-charge-point-protocol/).
