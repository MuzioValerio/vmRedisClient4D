{-----------------------------------------------------------------------------
 Project: vmRedisClient4D
 Unit Name: vmRedis.Tests.Config
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    Muzio Valerio
 Date:      29-dic-2026

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.

 Info:
   Transport e server Redis usati dai test, in un punto solo (punti 24 e 27).
   Si scelgono con le variabili d'ambiente, senza ricompilare:

     REDIS_TEST_TRANSPORT  synapse (default), rtl, indy, grijjy
     REDIS_TEST_HOST       localhost
     REDIS_TEST_PORT       6379
     REDIS_TEST_PASSWORD   nessuna
     REDIS_TEST_DB         0

   Il transport grijjy si linka solo con il simbolo REDIS_TEST_GRIJJY: carica
   ssleay32.dll e libeay32.dll all'avvio, anche senza TLS, e se mancano il
   programma dei test non parte (punto 25).

 History:
 - 29/12/2026 - prima versione
-----------------------------------------------------------------------------}

unit vmRedis.Tests.Config;

interface

uses
  vmRedis.Connection.Config;

/// <summary>Nome del transport da usare nei test.</summary>
function TestTransport: string;

/// <summary>Configurazione di connessione al server dei test.</summary>
function TestConfig: TvmRedisConnectionConfig;

/// <summary>Descrizione per il banner iniziale.</summary>
function TestTarget: string;

implementation

uses
{$IFDEF REDIS_TEST_GRIJJY}
  vmRedis.Transport.Grijjy,
{$ENDIF}
  vmRedis.Transport.Synapse,
  vmRedis.Transport.Rtl,
  vmRedis.Transport.Indy,
  System.SysUtils;

function EnvOrDefault(const aName, aDefault: string): string;
begin
  Result := GetEnvironmentVariable(aName).Trim;
  if Result = '' then
    Result := aDefault;
end;

function TestTransport: string;
begin
  Result := EnvOrDefault('REDIS_TEST_TRANSPORT', 'synapse').ToLower;
end;

function TestConfig: TvmRedisConnectionConfig;
begin
  Result.Host := EnvOrDefault('REDIS_TEST_HOST', 'localhost');
  Result.Port := StrToInt(EnvOrDefault('REDIS_TEST_PORT', '6379'));
  Result.Password := EnvOrDefault('REDIS_TEST_PASSWORD', '');
  Result.Database := StrToInt(EnvOrDefault('REDIS_TEST_DB', '0'));
end;

function TestTarget: string;
begin
  var lConfig := TestConfig;
  Result := Format('%s su %s:%d db %d', [TestTransport, lConfig.Host, lConfig.Port, lConfig.Database]);
end;

end.
