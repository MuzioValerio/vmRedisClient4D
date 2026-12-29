{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Indy.TaurusTLS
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
   TLS per il transport 'indy' tramite TaurusTLS (OpenSSL 3).
   Basta aggiungere questa unit alla uses: nella initialization si registra
   presso TvmRedisIndyTransport, e da quel momento UseSSL = True funziona
   con il provider 'indy'.

   Impostazioni:
     - TLS 1.2 minimo (1.3 se il server lo offre);
     - SNI con il nome host (TaurusTLS lo omette se Host è un indirizzo IP);
     - ValidateSSLCertificate = True: verifica della catena con lo store di
       sistema e del nome host del certificato;
     - ClientCertificatePath: file PEM con certificato e chiave privata
       (mTLS), ClientCertificatePassword se la chiave è cifrata.

   A runtime servono le DLL di OpenSSL 3 (libssl-3 / libcrypto-3, con il
   suffisso -x64 a 64 bit) accanto all'eseguibile o nel PATH.

 History:
 - 22/12/2026 - prima versione
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Indy.TaurusTLS;

interface

implementation

uses
  System.SysUtils, System.Classes,
  IdIOHandlerSocket,
  TaurusTLS,
  vmRedis.Connection.Config,
  vmRedis.Transport.Indy;

type
  // Fornisce a TaurusTLS la password della chiave privata. TaurusTLS la
  // chiede con un evento "of object", quindi serve un oggetto: è un
  // componente posseduto dall'IOHandler e si libera con lui
  TvmKeyPasswordProvider = class(TComponent)
  strict private
    FPassword: string;
  public
    constructor Create(aOwner: TComponent; const aPassword: string); reintroduce;
    procedure GetPassword(aSender: TObject; var vPassword: string; const aIsWrite: Boolean; var vOk: Boolean);
  end;

constructor TvmKeyPasswordProvider.Create(aOwner: TComponent; const aPassword: string);
begin
  inherited Create(aOwner);
  FPassword := aPassword;
end;

procedure TvmKeyPasswordProvider.GetPassword(aSender: TObject; var vPassword: string; const aIsWrite: Boolean; var vOk: Boolean);
begin
  vPassword := FPassword;
  vOk := True;
end;

function CreateTaurusHandler(const aConfig: TvmRedisConnectionConfig; aOwner: TComponent): TIdIOHandlerSocket;
begin
  var lHandler := TTaurusTLSIOHandlerSocket.Create(aOwner);

  // TLS implicito: si negozia subito dopo la connessione TCP
  lHandler.PassThrough := False;

  lHandler.SSLOptions.Mode := sslmClient;
  lHandler.SSLOptions.MinTLSVersion := TLSv1_2;

  if aConfig.ValidateSSLCertificate then
  begin
    lHandler.SSLOptions.VerifyMode := [sslvrfPeer];
    lHandler.SSLOptions.VerifyHostname := True;
    lHandler.SSLOptions.UseSystemRootCACertificateStore := True;
  end
  else
  begin
    lHandler.SSLOptions.VerifyMode := [];
    lHandler.SSLOptions.VerifyHostname := False;
  end;

  var lCertPath := aConfig.ClientCertificatePath.Trim;
  if lCertPath <> '' then
  begin
    lHandler.ClientCert.PublicKey := lCertPath;
    lHandler.ClientCert.PrivateKey := lCertPath;

    var lKeyPassword := aConfig.ClientCertificatePassword.Trim;
    if lKeyPassword <> '' then
      lHandler.OnGetPassword := TvmKeyPasswordProvider.Create(lHandler, lKeyPassword).GetPassword;
  end;

  Result := lHandler;
end;

initialization
  TvmRedisIndyTransport.RegisterTLS('taurustls', CreateTaurusHandler);

end.
