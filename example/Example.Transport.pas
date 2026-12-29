{-----------------------------------------------------------------------------
 Project: vmRedisClient4D - esempi
 Unit Name: Example.Transport
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    Muzio Valerio
 Date:      22-dic-2026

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
   Scelta del transport e del server Redis per gli esempi, senza ricompilare.

   All'avvio l'esempio chiama SelectExampleTransport, che:
     - legge il parametro -transport:<nome> dalla riga di comando
       (in IDE: Run > Parameters), per esempio -transport:rtl;
     - altrimenti mostra un menu con i transport linkati nell'esempio.
   Poi ogni procedura dell'esempio usa ExampleTransport come provider.

   Il server Redis si sceglie con altri due parametri facoltativi:
     -host:<nome o IP>  (senza parametro: localhost)
     -port:<porta>      (senza parametro: 6379)
   Per esempio: ExampleConsole -transport:rtl -host:redis.example.com -port:6380

   Transport linkati negli esempi: synapse, rtl, indy.

   'grijjy' è facoltativo: si linka solo definendo il simbolo REDIS_GRIJJY
   (Project > Options > Delphi Compiler > Conditional defines, poi Build).
   Il motivo: GrijjyFoundation carica ssleay32.dll e libeay32.dll
   (OpenSSL 1.0.x) all'avvio del programma, anche senza TLS e anche se poi
   si sceglie un altro transport. Se mancano, il programma non parte
   (Runtime error 217). La unit è nella uses di questa unit e non nei .dpr,
   perché l'IDE riscrive la uses dei .dpr e può perdere le direttive $IFDEF.

   Il TLS con 'indy' richiede anche la unit vmRedis.Transport.Indy.TaurusTLS
   (TaurusTLS installato e DLL di OpenSSL 3): non è linkata negli esempi,
   che si collegano a Redis senza TLS.

 History:
 - 22/12/2026 - prima versione
 - 29/12/2026 - transport grijjy facoltativo, con il simbolo REDIS_GRIJJY
 - 29/12/2026 - parametri -host e -port
-----------------------------------------------------------------------------}

unit Example.Transport;

interface

/// <summary>
///   Sceglie il transport (dal parametro -transport:<nome> o da un menu) e
///   legge il server Redis dai parametri -host:<nome> e -port:<porta>.
///   Va chiamata una volta, all'inizio del programma.
/// </summary>
procedure SelectExampleTransport;

/// <summary>
///   Il transport scelto con SelectExampleTransport ('synapse' se non è
///   stata chiamata).
/// </summary>
function ExampleTransport: string;

/// <summary>
///   L'host passato con -host, altrimenti il default della libreria.
/// </summary>
function ExampleHost: string;

/// <summary>
///   La porta passata con -port, altrimenti il default della libreria.
/// </summary>
function ExamplePort: Word;

implementation

uses
{$IFDEF REDIS_GRIJJY}
  vmRedis.Transport.Grijjy,
{$ENDIF}
  System.SysUtils,
  vmRedis.Types;

const
{$IFDEF REDIS_GRIJJY}
  TRANSPORTS: array[1..4] of string = ('synapse', 'rtl', 'indy', 'grijjy');
{$ELSE}
  TRANSPORTS: array[1..3] of string = ('synapse', 'rtl', 'indy');
{$ENDIF}

var
  GTransport: string = 'synapse';
  GHost: string = DEFAULT_REDIS_HOST;
  GPort: Word = DEFAULT_REDIS_PORT;

function IsKnownTransport(const aName: string): Boolean;
var
  lIndex: Integer;
begin
  Result := False;

  for lIndex := Low(TRANSPORTS) to High(TRANSPORTS) do
    if SameText(TRANSPORTS[lIndex], aName) then
      Exit(True);
end;

function AskTransport: string;
var
  lIndex: Integer;
  lInput: string;
begin
  Writeln('Transport disponibili:');
  for lIndex := Low(TRANSPORTS) to High(TRANSPORTS) do
    Writeln(Format('  %d) %s', [lIndex, TRANSPORTS[lIndex]]));

  Write(Format('Scegli il transport [1-%d, INVIO = %s]: ', [High(TRANSPORTS), TRANSPORTS[1]]));
  Readln(lInput);

  lIndex := StrToIntDef(Trim(lInput), Low(TRANSPORTS));
  if (lIndex < Low(TRANSPORTS)) or (lIndex > High(TRANSPORTS)) then
  begin
    Writeln('Scelta non valida: uso ', TRANSPORTS[1]);
    lIndex := Low(TRANSPORTS);
  end;

  Result := TRANSPORTS[lIndex];
end;

procedure ReadServerParams;
var
  lValue: string;
  lPort: Integer;
begin
  if FindCmdLineSwitch('host', lValue, True, [clstValueAppended]) and (lValue <> '') then
    GHost := lValue;

  if FindCmdLineSwitch('port', lValue, True, [clstValueAppended]) then
  begin
    lPort := StrToIntDef(lValue, 0);

    if (lPort >= 1) and (lPort <= High(Word)) then
      GPort := lPort
    else
      Writeln(Format('Porta non valida: "%s", uso %d', [lValue, GPort]));
  end;
end;

procedure SelectExampleTransport;
var
  lValue: string;
begin
  if FindCmdLineSwitch('transport', lValue, True, [clstValueAppended]) and IsKnownTransport(lValue) then
    GTransport := LowerCase(lValue)
  else
  begin
    if SameText(lValue, 'grijjy') then
      Writeln('Transport grijjy non linkato: ricompila con il simbolo REDIS_GRIJJY')
    else if lValue <> '' then
      Writeln('Transport sconosciuto: ', lValue);

    GTransport := AskTransport;
  end;

  ReadServerParams;

  Writeln('Transport in uso: ', GTransport);
  Writeln(Format('Server Redis: %s:%d', [GHost, GPort]));
  Writeln;
end;

function ExampleTransport: string;
begin
  Result := GTransport;
end;

function ExampleHost: string;
begin
  Result := GHost;
end;

function ExamplePort: Word;
begin
  Result := GPort;
end;

end.
