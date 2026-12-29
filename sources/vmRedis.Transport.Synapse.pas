{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Synapse
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    Muzio Valerio
 Date:      14-dic-2025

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
   Transport Redis basato su Synapse (TTCPBlockSocket + ssl_openssl3).
   Aggiunge autoregistrazione nel Registry:
    - includere questa unit nel progetto per abilitare il provider 'synapse'.
 Purpose:
 History:
  - Updated:   2026 - Implementa IvmRedisTransport (alias IvmRedisSynapseTransport),
                      autoregistrazione nel Registry con ID = 'synapse'
 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
 - Updated:   29/12/2026 - deriva da TvmRedisBufferedTransport (#20): dopo un
   timeout la connessione viene chiusa (#4), le righe RESP sono decodificate
   in UTF-8 e una password errata non viene ritentata. TLS: negozia 1.2 o 1.3,
   invia SNI e verifica il nome host; con ValidateSSLCertificate = True
   richiede CACertificatePath (#9)
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Synapse;

interface

uses
  System.SysUtils, System.Classes,
  synsock, blcksock, ssl_openssl3,
  vmRedis.Types,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Base,
  vmRedis.Transport.Registry,
  vmRedis.Connection.Config;

const
  SYNAPSE_PROVIDER = 'synapse';

type
  TvmRedisSynapseTransport = class(TvmRedisBufferedTransport)
  strict private
    FSocket: TTCPBlockSocket;

    procedure StartTLS;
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

{ TvmRedisSynapseTransport }

class function TvmRedisSynapseTransport.New(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport;
begin
  Result := TvmRedisSynapseTransport.Create(aConfig, aLogger);
end;

constructor TvmRedisSynapseTransport.Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
begin
  // ssl_openssl3 non carica le CA di sistema: senza un file di CA la verifica
  // fallirebbe sempre, con un errore di handshake che non dice il motivo
  if aConfig.UseSSL and aConfig.ValidateSSLCertificate and (aConfig.CACertificatePath.Trim = '') then
    raise EvmRedisConfigException.Create(
      'Il transport "synapse" richiede CACertificatePath (file PEM delle CA) ' +
      'quando ValidateSSLCertificate = True');

  inherited Create(aConfig, aLogger);
end;

destructor TvmRedisSynapseTransport.Destroy;
begin
  // inherited chiama Disconnect, che usa ancora il socket
  inherited;
  FSocket.Free;
end;

function TvmRedisSynapseTransport.TransportName: string;
begin
  Result := SYNAPSE_PROVIDER;
end;

procedure TvmRedisSynapseTransport.StartTLS;
begin
  // LT_all: OpenSSL 3 negozia la versione migliore (TLS 1.2 o 1.3)
  FSocket.SSL.SSLType := LT_all;

  // Con SNIHost ssl_openssl3 invia SNI e verifica il nome host (SSL_set1_host)
  FSocket.SSL.SNIHost := FConfig.Host;

  FSocket.SSL.VerifyCert := FConfig.ValidateSSLCertificate;
  if FConfig.CACertificatePath.Trim <> '' then
    FSocket.SSL.CertCAFile := FConfig.CACertificatePath.Trim;

  if FConfig.ClientCertificatePath.Trim <> '' then
  begin
    FSocket.SSL.CertificateFile := FConfig.ClientCertificatePath.Trim;

    if FConfig.ClientCertificatePassword.Trim <> '' then
      FSocket.SSL.KeyPassword := FConfig.ClientCertificatePassword.Trim;
  end;

  FSocket.SSLDoConnect;
  if FSocket.LastError <> 0 then
    raise EvmRedisConnectionException.CreateFmt('Errore handshake SSL: %s %s',
      [FSocket.LastErrorDesc, FSocket.SSL.LastErrorDesc]);
end;

procedure TvmRedisSynapseTransport.DoConnect;
begin
  DoDisconnect;

  FSocket := TTCPBlockSocket.Create;
  FSocket.ConnectionTimeout := FConfig.ConnectionTimeout;
  FSocket.SetSendTimeout(FConfig.WriteTimeout);
  FSocket.SetRecvTimeout(FConfig.ReadTimeout);

  FSocket.Connect(FConfig.Host, IntToStr(FConfig.Port));
  if FSocket.LastError <> 0 then
    raise EvmRedisConnectionException.Create('Errore connessione TCP: ' + FSocket.LastErrorDesc);

  if FConfig.UseSSL then
    StartTLS;
end;

procedure TvmRedisSynapseTransport.DoDisconnect;
begin
  if not Assigned(FSocket) then
    Exit;

  try
    FSocket.CloseSocket;
  except
    on E: Exception do
      Log('errore chiusura socket: ' + E.Message, True);
  end;

  FreeAndNil(FSocket);
end;

procedure TvmRedisSynapseTransport.DoSend(const aData: TBytes);
begin
  FSocket.ResetLastError;

  var lSent := FSocket.SendBuffer(@aData[0], Length(aData));

  if FSocket.LastError <> 0 then
    raise EvmRedisConnectionException.Create(FSocket.LastErrorDesc);

  if lSent <> Length(aData) then
    raise EvmRedisConnectionException.CreateFmt('Invio interrotto: %d byte su %d', [lSent, Length(aData)]);
end;

function TvmRedisSynapseTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
begin
  FSocket.ResetLastError;

  // Con il TLS i byte già decifrati possono essere in OpenSSL e non sul
  // socket: WaitingData li vede, CanRead no
  if (FSocket.WaitingData = 0) and (not FSocket.CanRead(aTimeoutMs)) then
  begin
    if (FSocket.LastError <> 0) and (FSocket.LastError <> WSAETIMEDOUT) then
      raise EvmRedisConnectionException.Create(FSocket.LastErrorDesc);

    Exit(0);
  end;

  Result := FSocket.RecvBuffer(@aBuffer[aOffset], aCount);

  if (Result <= 0) or (FSocket.LastError <> 0) then
    raise EvmRedisConnectionException.Create('Connessione chiusa dal server: ' + FSocket.LastErrorDesc);
end;

// ---------------------------------------------------------------------------
// Autoregistrazione
// ---------------------------------------------------------------------------

initialization
  TvmRedisTransportRegistry.RegisterProvider(SYNAPSE_PROVIDER,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TvmRedisSynapseTransport.New(aConfig, aLogger);
    end);

end.
