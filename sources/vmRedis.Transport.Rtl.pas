{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Rtl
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
   Transport 'rtl' (punto 23): usa solo System.Net.Socket, nessuna libreria
   esterna. Funziona con qualsiasi edizione di Delphi, Community compresa.

   Limiti:
     - niente TLS: con UseSSL = True il costruttore solleva
       EvmRedisConfigException;
     - solo IPv4: TSocket dell'RTL crea il socket con PF_INET.

 History:
 - 22/12/2026 - prima versione
 - 29/12/2026 - keepalive con tempi espliciti: prima sonda dopo KeepAliveInterval
   secondi, poi una ogni 10 s (con il solo SO_KEEPALIVE Windows aspetta 2 ore)
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Rtl;

interface

uses
  System.SysUtils, System.Classes, System.Types, System.Net.Socket,
  vmRedis.Types,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Base,
  vmRedis.Transport.Registry,
  vmRedis.Connection.Config;

const
  RTL_PROVIDER = 'rtl';

type
  TvmRedisRtlTransport = class(TvmRedisBufferedTransport)
  strict private
    FSocket: TSocket;

    procedure SetIntOption(aLevel, aOption, aValue: Integer);
    procedure ApplyKeepAlive;
    procedure CheckPendingConnectError;
  protected
    function  TransportName: string; override;
    procedure DoConnect; override;
    procedure DoDisconnect; override;
    procedure DoSend(const aData: TBytes); override;
    function  DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer; override;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
    destructor Destroy; override;

    class function New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger = nil): IvmRedisTransport;
  end;

implementation

uses
{$IFDEF MSWINDOWS}
  Winapi.Winsock2;
{$ENDIF}
{$IFDEF POSIX}
  Posix.SysSocket, Posix.NetinetIn, Posix.NetinetTCP;
{$ENDIF}

type
  // Winapi.Winsock2 dichiara anche lui un tipo TSocket: qui sotto la classe
  // dell'RTL va sempre qualificata con il nome della unit.
  // La sottoclasse dà accesso a WaitForData, che in TSocket è protected.
  TSocketAccess = class(System.Net.Socket.TSocket);

const
  NO_FLAGS: TSocketFlags = [];

{$IFDEF MSWINDOWS}
  // Da mstcpip.h (IOC_IN or IOC_VENDOR or 4): Winapi.Winsock2 non lo dichiara
  SIO_KEEPALIVE_VALS = Cardinal($98000004);

type
  // struct tcp_keepalive di mstcpip.h; i tempi sono in millisecondi
  TTcpKeepAlive = record
    OnOff: Cardinal;
    KeepAliveTime: Cardinal;
    KeepAliveInterval: Cardinal;
  end;
{$ENDIF}

{ TvmRedisRtlTransport }

class function TvmRedisRtlTransport.New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport;
begin
  Result := TvmRedisRtlTransport.Create(aConfig, aLogger);
end;

constructor TvmRedisRtlTransport.Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
begin
  if aConfig.UseSSL then
    raise EvmRedisConfigException.Create(
      'Il transport "rtl" non supporta TLS: usare "synapse", "grijjy", ' +
      'oppure "indy" con vmRedis.Transport.Indy.TaurusTLS nella uses');

  inherited Create(aConfig, aLogger);
end;

destructor TvmRedisRtlTransport.Destroy;
begin
  // inherited chiama Disconnect, che usa ancora il socket
  inherited;
  FSocket.Free;
end;

function TvmRedisRtlTransport.TransportName: string;
begin
  Result := RTL_PROVIDER;
end;

procedure TvmRedisRtlTransport.SetIntOption(aLevel, aOption, aValue: Integer);
begin
{$IFDEF MSWINDOWS}
  Winapi.Winsock2.setsockopt(FSocket.Handle, aLevel, aOption, MarshaledAString(@aValue), SizeOf(aValue));
{$ENDIF}
{$IFDEF POSIX}
  Posix.SysSocket.setsockopt(FSocket.Handle, aLevel, aOption, aValue, SizeOf(aValue));
{$ENDIF}
end;

procedure TvmRedisRtlTransport.ApplyKeepAlive;
{$IFDEF MSWINDOWS}
var
  lValues: TTcpKeepAlive;
  lReturned: Cardinal;
{$ENDIF}
begin
  SetIntOption(SOL_SOCKET, SO_KEEPALIVE, 1);

{$IFDEF MSWINDOWS}
  lValues.OnOff := 1;
  lValues.KeepAliveTime := KeepAliveIdleMs;
  lValues.KeepAliveInterval := KEEPALIVE_PROBE_MS;

  // Se fallisce la connessione resta valida, con i tempi di sistema
  lReturned := 0;
  if WSAIoctl(FSocket.Handle, SIO_KEEPALIVE_VALS, @lValues, SizeOf(lValues), nil, 0, lReturned, nil, nil) <> 0 then
    Log(Format('keepalive: tempi non impostati (errore %d), restano quelli di sistema', [WSAGetLastError]), True);
{$ENDIF}

{$IFDEF LINUX}
  // Su Linux i tempi sono in secondi
  {$WARN SYMBOL_PLATFORM OFF}
  SetIntOption(IPPROTO_TCP, TCP_KEEPIDLE, KeepAliveIdleMs div 1000);
  SetIntOption(IPPROTO_TCP, TCP_KEEPINTVL, KEEPALIVE_PROBE_MS div 1000);
  {$WARN SYMBOL_PLATFORM DEFAULT}
{$ENDIF}
end;

procedure TvmRedisRtlTransport.CheckPendingConnectError;
var
  lError: Integer;
{$IFDEF MSWINDOWS}
  lLen: Integer;
{$ENDIF}
{$IFDEF POSIX}
  lLen: socklen_t;
{$ENDIF}
begin
  // Con ConnectTimeout > 0, TSocket.Connect usa un connect non bloccante
  // seguito da select, e segna il socket come connesso anche quando la
  // connessione è stata rifiutata. L'esito vero si legge in SO_ERROR.
  lError := 0;
  lLen := SizeOf(lError);
{$IFDEF MSWINDOWS}
  Winapi.Winsock2.getsockopt(FSocket.Handle, SOL_SOCKET, SO_ERROR, MarshaledAString(@lError), lLen);
{$ENDIF}
{$IFDEF POSIX}
  Posix.SysSocket.getsockopt(FSocket.Handle, SOL_SOCKET, SO_ERROR, lError, lLen);
{$ENDIF}

  if lError <> 0 then
    raise EvmRedisConnectionException.CreateFmt('Connessione a %s:%d fallita: %s',
      [FConfig.Host, FConfig.Port, SysErrorMessage(lError)]);
end;

procedure TvmRedisRtlTransport.DoConnect;
begin
  DoDisconnect;

  FSocket := System.Net.Socket.TSocket.Create(TSocketType.TCP);

  FSocket.ConnectTimeout := FConfig.ConnectionTimeout;

  FSocket.Connect(FConfig.Host, '', '', FConfig.Port);
  CheckPendingConnectError;

  // Il timeout di invio va impostato DOPO Connect: TSocket.CreateSocket
  // prova ad applicarlo prima di aver assegnato l'handle, cioè su un socket
  // non valido, e l'impostazione va persa senza errori
  FSocket.SendTimeout := FConfig.WriteTimeout;

  // Redis risponde a ogni comando: con Nagle attivo i comandi piccoli
  // aspetterebbero l'ACK del precedente
  SetIntOption(IPPROTO_TCP, TCP_NODELAY, 1);

  if FConfig.KeepAlive then
    ApplyKeepAlive;
end;

procedure TvmRedisRtlTransport.DoDisconnect;
begin
  if not Assigned(FSocket) then
    Exit;

  try
    // Close(True) evita shutdown + svuotamento del socket, che potrebbe
    // bloccarsi se il server non chiude dal suo lato
    if TSocketState.Connected in FSocket.State then
      FSocket.Close(True);
  except
    on E: Exception do
      Log('errore chiusura socket: ' + E.Message, True);
  end;

  try
    FreeAndNil(FSocket);
  except
    on E: Exception do
      Log('errore rilascio socket: ' + E.Message, True);
  end;
end;

procedure TvmRedisRtlTransport.DoSend(const aData: TBytes);
var
  lSent: Integer;
begin
  lSent := 0;

  while lSent < Length(aData) do
  begin
    // NO_FLAGS è obbligatorio: senza un TSocketFlags come terzo argomento il
    // compilatore sceglie Send(const B: array of Byte; Offset, Count), che
    // tratta aData[lSent] come array di UN byte e la lunghezza come offset
    var lCount := FSocket.Send(aData[lSent], Length(aData) - lSent, NO_FLAGS);

    if lCount <= 0 then
      raise EvmRedisConnectionException.Create('Invio interrotto: connessione chiusa');

    Inc(lSent, lCount);
  end;
end;

function TvmRedisRtlTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
var
  lWait: Cardinal;
begin
  if aTimeoutMs < 0 then
    lWait := INFINITE
  else
    lWait := Cardinal(aTimeoutMs);

  case TSocketAccess(FSocket).WaitForData(lWait) of
    TWaitResult.wrSignaled:
      ; // dati disponibili (o connessione chiusa: lo dice Receive)
    TWaitResult.wrTimeout:
      Exit(0);
  else
    raise EvmRedisConnectionException.Create('Errore in attesa di dati dal socket');
  end;

  // NO_FLAGS per lo stesso motivo di DoSend: l'overload con open array
  // inoltre aspetta finché non ha letto tutti i byte richiesti
  Result := FSocket.Receive(aBuffer[aOffset], aCount, NO_FLAGS);

  // Dati segnalati da select ma 0 byte letti: il server ha chiuso
  if Result <= 0 then
    raise EvmRedisConnectionException.Create('Connessione chiusa dal server');
end;

// ---------------------------------------------------------------------------
// Autoregistrazione
// ---------------------------------------------------------------------------

initialization
  TvmRedisTransportRegistry.RegisterProvider(RTL_PROVIDER,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TvmRedisRtlTransport.New(aConfig, aLogger);
    end);

end.
