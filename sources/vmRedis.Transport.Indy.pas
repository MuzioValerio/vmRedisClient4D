{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Indy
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
   Transport 'indy' (punto 22): TIdTCPClient di Indy, incluso in ogni
   edizione di Delphi, Community compresa.

   Il TLS non è in questa unit: chi non lo usa non deve installare nulla
   oltre a Indy. Una unit di TLS (per esempio vmRedis.Transport.Indy.TaurusTLS)
   si aggancia con RegisterTLS nella sua initialization, fornendo l'IOHandler
   da usare quando UseSSL = True. Senza una unit di TLS nella uses, UseSSL
   solleva EvmRedisConfigException alla creazione del transport.

   Lettura: TvmRedisBufferedTransport chiede i byte a DoReceive, che li
   prende dal buffer interno di Indy o aspetta il socket per al massimo il
   timeout richiesto. ReadTimeout di Indy non viene usato.

 History:
 - 22/12/2026 - prima versione
 - 29/12/2026 - keepalive: usa KeepAliveInterval della configurazione
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Indy;

interface

uses
  System.SysUtils, System.Classes,
  IdTCPClient, IdIOHandlerSocket,
  vmRedis.Types,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Base,
  vmRedis.Transport.Registry,
  vmRedis.Connection.Config;

const
  INDY_PROVIDER = 'indy';

type
  // Crea l'IOHandler TLS di una connessione. aOwner è il TIdTCPClient, che
  // ne diventa proprietario e lo libera
  TvmRedisIndyTLSFactory = reference to function(const aConfig: TvmRedisConnectionConfig;
    aOwner: TComponent): TIdIOHandlerSocket;

  TvmRedisIndyTransport = class(TvmRedisBufferedTransport)
  strict private
    class var FTLSFactory: TvmRedisIndyTLSFactory;
    class var FTLSName: string;
  strict private
    FClient: TIdTCPClient;

    procedure ApplySocketOptions;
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

    // Chiamata dalla initialization di una unit di TLS. aName compare nei log
    class procedure RegisterTLS(const aName: string; const aFactory: TvmRedisIndyTLSFactory);
    class function  TLSName: string;
  end;

implementation

uses
  IdGlobal, IdStackConsts, IdExceptionCore;

{ TvmRedisIndyTransport }

class procedure TvmRedisIndyTransport.RegisterTLS(const aName: string; const aFactory: TvmRedisIndyTLSFactory);
begin
  FTLSName := aName;
  FTLSFactory := aFactory;
end;

class function TvmRedisIndyTransport.TLSName: string;
begin
  Result := FTLSName;
end;

class function TvmRedisIndyTransport.New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport;
begin
  Result := TvmRedisIndyTransport.Create(aConfig, aLogger);
end;

constructor TvmRedisIndyTransport.Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
begin
  if aConfig.UseSSL and not Assigned(FTLSFactory) then
    raise EvmRedisConfigException.Create(
      'Il transport "indy" senza una unit di TLS non supporta UseSSL: ' +
      'aggiungere vmRedis.Transport.Indy.TaurusTLS alla uses');

  inherited Create(aConfig, aLogger);
end;

destructor TvmRedisIndyTransport.Destroy;
begin
  // inherited chiama Disconnect, che usa ancora il client
  inherited;
  FClient.Free;
end;

function TvmRedisIndyTransport.TransportName: string;
begin
  if FConfig.UseSSL then
    Result := INDY_PROVIDER + '+' + FTLSName
  else
    Result := INDY_PROVIDER;
end;

procedure TvmRedisIndyTransport.ApplySocketOptions;
begin
  var lBinding := FClient.Socket.Binding;

  // Redis risponde a ogni comando: con Nagle attivo i comandi piccoli
  // aspetterebbero l'ACK del precedente
  lBinding.UseNagle := False;

  if FConfig.KeepAlive then
    lBinding.SetKeepAliveValues(True, KeepAliveIdleMs, KEEPALIVE_PROBE_MS);

{$IFDEF MSWINDOWS}
  // Indy non ha un timeout di scrittura: su Windows SO_SNDTIMEO vuole i
  // millisecondi in un intero. Sulle altre piattaforme vuole una timeval
  // e non viene impostato
  if FConfig.WriteTimeout > 0 then
    lBinding.SetSockOpt(Id_SOL_SOCKET, Id_SO_SNDTIMEO, FConfig.WriteTimeout);
{$ENDIF}
end;

procedure TvmRedisIndyTransport.DoConnect;
begin
  DoDisconnect;

  FClient := TIdTCPClient.Create(nil);
  FClient.Host := FConfig.Host;
  FClient.Port := FConfig.Port;
  FClient.ConnectTimeout := FConfig.ConnectionTimeout;

  // L'IOHandler TLS appartiene a FClient (aOwner) e si libera con lui
  if FConfig.UseSSL then
    FClient.IOHandler := FTLSFactory(FConfig, FClient);

  FClient.Connect;
  ApplySocketOptions;
end;

procedure TvmRedisIndyTransport.DoDisconnect;
begin
  if not Assigned(FClient) then
    Exit;

  try
    // False: niente close_notify TLS, che con un server bloccato potrebbe
    // non tornare. La base ha già mandato QUIT
    FClient.Disconnect(False);
  except
    on E: Exception do
      Log('errore chiusura connessione: ' + E.Message, True);
  end;

  try
    FreeAndNil(FClient);
  except
    on E: Exception do
      Log('errore rilascio client: ' + E.Message, True);
  end;
end;

procedure TvmRedisIndyTransport.DoSend(const aData: TBytes);
begin
  // Write invia tutti i byte o solleva un'eccezione
  FClient.IOHandler.Write(TIdBytes(aData));
end;

function TvmRedisIndyTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
var
  lChunk: TIdBytes;
begin
  var lIO := FClient.IOHandler;

  if lIO.InputBufferIsEmpty then
  begin
    if aTimeoutMs < 0 then
      lIO.CheckForDataOnSource(IdTimeoutInfinite)
    else
      lIO.CheckForDataOnSource(aTimeoutMs);

    // Solleva EIdConnClosedGracefully solo se il server ha chiuso e il
    // buffer è vuoto: i byte arrivati prima della chiusura si leggono
    lIO.CheckForDisconnect(True, False);

    if lIO.InputBufferIsEmpty then
      Exit(0); // timeout
  end;

  Result := lIO.InputBuffer.Size;
  if Result > aCount then
    Result := aCount;

  lIO.InputBuffer.ExtractToBytes(lChunk, Result, False);
  Move(lChunk[0], aBuffer[aOffset], Result);
end;

// ---------------------------------------------------------------------------
// Autoregistrazione
// ---------------------------------------------------------------------------

initialization
  TvmRedisTransportRegistry.RegisterProvider(INDY_PROVIDER,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TvmRedisIndyTransport.New(aConfig, aLogger);
    end);

end.
