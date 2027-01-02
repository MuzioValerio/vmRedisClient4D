{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Grijjy
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    Muzio Valerio / Claude AI Assistant
 Date:      02-apr-2026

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
   Transport Redis basato su GrijjyFoundation (TgoClientSocketManager) per
   Windows e Linux.
   
   Features:
   - SSL/TLS con OpenSSL 1.0.x, senza verifica del certificato del server:
     con UseSSL serve ValidateSSLCertificate = False
   - Alta performance con I/O asincrono (event-based)
   - Supporto completo Redis (AUTH, SELECT, PIPELINE, ecc.)
   - Auto-registrazione nel Registry con ID = 'grijjy'
   
   Dipendenze:
   - GrijjyFoundation: https://github.com/grijjy/GrijjyFoundation
   - Unità necessarie: Grijjy.SocketPool.Win/Linux, Grijjy.OpenSSL

   Utilizzo:
     uses vmRedis.Transport.Grijjy;
     var Transport := TvmRedisTransportRegistry.Acquire('grijjy', Config, Logger);
 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
 - Updated:   29/12/2026 - deriva da TvmRedisBufferedTransport (#20): lettura
   con buffer indicizzato invece di uno spostamento per ogni byte (#14).
   UseSSL con ValidateSSLCertificate = True solleva EvmRedisConfigException,
   perché GrijjyFoundation non verifica il certificato (#9)
 - Updated:   29/12/2026 - in Windows rileva la chiusura della connessione da parte
   del server, che GrijjyFoundation non segnala (#19)
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Grijjy;

interface

uses
  System.SysUtils,
  System.Classes,
  System.SyncObjs,
  System.Diagnostics,
  System.IOUtils,
{$IFDEF MSWINDOWS}
  Grijjy.SocketPool.Win,
{$ELSE}
  Grijjy.SocketPool.Linux,
{$ENDIF}
  Grijjy.OpenSSL,
  vmRedis.Types,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Base,
  vmRedis.Transport.Registry,
  vmRedis.Connection.Config;

const
  GRIJJY_PROVIDER = 'grijjy';

type
  TvmRedisGrijjyTransport = class(TvmRedisBufferedTransport)
  strict private
    FSocket: TgoSocketConnection;
    FManager: TgoClientSocketManager;

    // Byte arrivati dai thread di I/O di Grijjy e non ancora letti:
    // FIncoming[FIncomingPos .. FIncomingEnd - 1]. Protetti da FIncomingLock
    FIncoming: TBytes;
    FIncomingPos: Integer;
    FIncomingEnd: Integer;
    FDisconnected: Boolean;
    FIncomingLock: TCriticalSection;
    FIncomingEvent: TEvent;

    procedure SetupSSL;
    procedure ResetIncoming;
    function  PeerClosed: Boolean;
    function  TakeIncoming(var aBuffer: TBytes; aOffset, aCount: Integer): Integer;

    { Eventi di Grijjy, chiamati dai suoi thread di I/O }
    procedure OnSocketDisconnected;
    procedure OnSocketRecv(const aBuffer: Pointer; const aSize: Integer);
  protected
    function  TransportName: string; override;
    procedure DoConnect; override;
    procedure DoDisconnect; override;
    procedure DoSend(const aData: TBytes); override;
    function  DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer; override;
    function  SocketAlive: Boolean; override;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
    destructor Destroy; override;

    class function New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger = nil): IvmRedisTransport;
  end;

implementation

uses
{$IFDEF MSWINDOWS}
  Winapi.Winsock2,
{$ENDIF}
  System.Math;

{ TvmRedisGrijjyTransport }

class function TvmRedisGrijjyTransport.New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport;
begin
  Result := TvmRedisGrijjyTransport.Create(aConfig, aLogger);
end;

constructor TvmRedisGrijjyTransport.Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
begin
  if aConfig.UseSSL and aConfig.ValidateSSLCertificate then
    raise EvmRedisConfigException.Create(
      'Il transport "grijjy" non verifica il certificato del server: ' +
      'impostare ValidateSSLCertificate = False, oppure usare "synapse" o ' +
      '"indy" con vmRedis.Transport.Indy.TaurusTLS');

  inherited Create(aConfig, aLogger);

  FIncomingLock := TCriticalSection.Create;
  FIncomingEvent := TEvent.Create(nil, False, False, '');
  FManager := TgoClientSocketManager.Create;
end;

destructor TvmRedisGrijjyTransport.Destroy;
begin
  // inherited chiama Disconnect, che usa ancora socket, lock ed evento
  inherited;
  FManager.Free;
  FIncomingEvent.Free;
  FIncomingLock.Free;
end;

function TvmRedisGrijjyTransport.TransportName: string;
begin
  Result := GRIJJY_PROVIDER;
end;

function TvmRedisGrijjyTransport.SocketAlive: Boolean;
begin
  Result := Assigned(FSocket) and (FSocket.State = TgoConnectionState.Connected);
end;

// ---------------------------------------------------------------------------
// Dati in arrivo
// ---------------------------------------------------------------------------

procedure TvmRedisGrijjyTransport.ResetIncoming;
begin
  FIncomingLock.Enter;
  try
    FIncomingPos := 0;
    FIncomingEnd := 0;
    FDisconnected := False;
  finally
    FIncomingLock.Leave;
  end;

  FIncomingEvent.ResetEvent;
end;

procedure TvmRedisGrijjyTransport.OnSocketDisconnected;
begin
  FIncomingLock.Enter;
  try
    FDisconnected := True;
  finally
    FIncomingLock.Leave;
  end;

  FIncomingEvent.SetEvent;
end;

procedure TvmRedisGrijjyTransport.OnSocketRecv(const aBuffer: Pointer; const aSize: Integer);
begin
  if aSize <= 0 then
    Exit;

  FIncomingLock.Enter;
  try
    if FIncomingEnd + aSize > Length(FIncoming) then
    begin
      // Sposta in testa i byte non letti, poi allarga solo se non basta
      var lPending := FIncomingEnd - FIncomingPos;
      if (lPending > 0) and (FIncomingPos > 0) then
        Move(FIncoming[FIncomingPos], FIncoming[0], lPending);

      FIncomingPos := 0;
      FIncomingEnd := lPending;

      if lPending + aSize > Length(FIncoming) then
        SetLength(FIncoming, (lPending + aSize) * 2);
    end;

    Move(aBuffer^, FIncoming[FIncomingEnd], aSize);
    Inc(FIncomingEnd, aSize);
  finally
    FIncomingLock.Leave;
  end;

  FIncomingEvent.SetEvent;
end;

function TvmRedisGrijjyTransport.PeerClosed: Boolean;
{$IFDEF MSWINDOWS}
var
  lPoll: TWSAPollFD;
begin
  // In Windows Grijjy ignora la lettura di 0 byte, cioè la chiusura ordinata
  // da parte del server, e non chiama OnDisconnected: lo si chiede al sistema,
  // senza aspettare
  lPoll.fd := FSocket.Socket;
  lPoll.events := POLLIN;
  lPoll.revents := 0;

  Result := (WSAPoll(@lPoll, 1, 0) > 0) and ((lPoll.revents and (POLLHUP or POLLERR or POLLNVAL)) <> 0);
end;
{$ELSE}
begin
  // In Linux Grijjy riceve EPOLLRDHUP e chiama OnDisconnected
  Result := False;
end;
{$ENDIF}

function TvmRedisGrijjyTransport.TakeIncoming(var aBuffer: TBytes; aOffset, aCount: Integer): Integer;
begin
  FIncomingLock.Enter;
  try
    Result := FIncomingEnd - FIncomingPos;
    if Result > aCount then
      Result := aCount;

    if Result > 0 then
    begin
      Move(FIncoming[FIncomingPos], aBuffer[aOffset], Result);
      Inc(FIncomingPos, Result);

      if FIncomingPos = FIncomingEnd then
      begin
        FIncomingPos := 0;
        FIncomingEnd := 0;
      end;
    end
    else if FDisconnected then
      raise EvmRedisConnectionException.Create('Connessione chiusa dal server');
  finally
    FIncomingLock.Leave;
  end;
end;

// ---------------------------------------------------------------------------
// Primitive del transport
// ---------------------------------------------------------------------------

procedure TvmRedisGrijjyTransport.SetupSSL;
begin
  FSocket.SSL := True;

  if FConfig.ClientCertificatePath.Trim <> '' then
  begin
    FSocket.Certificate := TFile.ReadAllBytes(FConfig.ClientCertificatePath.Trim);

    if FConfig.ClientCertificatePassword.Trim <> '' then
      FSocket.Password := FConfig.ClientCertificatePassword.Trim;
  end;
end;

procedure TvmRedisGrijjyTransport.DoConnect;
begin
  DoDisconnect;
  ResetIncoming;

  FSocket := FManager.Request(FConfig.Host, FConfig.Port);
  if FSocket = nil then
    raise EvmRedisConnectionException.Create('Impossibile ottenere un socket dal manager');

  FSocket.OnDisconnected := OnSocketDisconnected;
  FSocket.OnRecv := OnSocketRecv;

  if FConfig.UseSSL then
    SetupSSL;

  if not FSocket.Connect then
    raise EvmRedisConnectionException.Create('Errore connessione socket Grijjy');

  // Grijjy non segnala una connessione rifiutata: si aspetta fino al timeout
  var lWatch := TStopwatch.StartNew;
  while (FSocket.State <> TgoConnectionState.Connected) and
        ((FConfig.ConnectionTimeout = 0) or (lWatch.ElapsedMilliseconds < FConfig.ConnectionTimeout)) do
    Sleep(1);

  if FSocket.State <> TgoConnectionState.Connected then
    raise EvmRedisConnectionException.Create('Timeout connessione');
end;

procedure TvmRedisGrijjyTransport.DoDisconnect;
begin
  if not Assigned(FSocket) then
    Exit;

  try
    // Release disconnette e disattiva gli eventi; l'oggetto lo libera poi
    // il manager, quando Grijjy non lo usa più
    FSocket.Disconnect;
    FManager.Release(FSocket);
  except
    on E: Exception do
      Log('errore chiusura socket: ' + E.Message, True);
  end;

  FSocket := nil;
end;

procedure TvmRedisGrijjyTransport.DoSend(const aData: TBytes);
begin
  if not FSocket.Send(aData) then
    raise EvmRedisConnectionException.Create('Errore invio dati al socket');
end;

function TvmRedisGrijjyTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
const
  // Ogni quanto, durante l'attesa, si controlla se il server ha chiuso
  PEER_CHECK_MS = 100;
var
  lWait: Cardinal;
begin
  var lWatch := TStopwatch.StartNew;

  while True do
  begin
    Result := TakeIncoming(aBuffer, aOffset, aCount);
    if Result > 0 then
      Exit;

    if aTimeoutMs < 0 then
      lWait := PEER_CHECK_MS
    else
    begin
      var lRemaining := aTimeoutMs - lWatch.ElapsedMilliseconds;
      if lRemaining <= 0 then
        Exit(0);

      lWait := Cardinal(Min(lRemaining, PEER_CHECK_MS));
    end;

    // L'evento può essere rimasto segnalato da dati già letti: in quel caso
    // il giro successivo non trova niente e torna ad aspettare
    if (FIncomingEvent.WaitFor(lWait) = wrTimeout) and PeerClosed then
    begin
      // Gli ultimi dati possono essere ancora in consegna nei thread di Grijjy
      FIncomingEvent.WaitFor(PEER_CHECK_MS);

      Result := TakeIncoming(aBuffer, aOffset, aCount);
      if Result = 0 then
        raise EvmRedisConnectionException.Create('Connessione chiusa dal server');

      Exit;
    end;
  end;
end;

// ---------------------------------------------------------------------------
// Autoregistrazione
// ---------------------------------------------------------------------------

initialization
  TvmRedisTransportRegistry.RegisterProvider(GRIJJY_PROVIDER,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TvmRedisGrijjyTransport.New(aConfig, aLogger);
    end);

end.
