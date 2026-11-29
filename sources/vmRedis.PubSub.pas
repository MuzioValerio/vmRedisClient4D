{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.PubSub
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
 Purpose:
 History:
  - Updated:  2026 - Usa IvmRedisTransport invece di IvmRedisSynapseTransport diretto,
                      crea il transport tramite Registry (provider configurabile)
 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
  - Updated:  13/11/2026 - PubSubNumSub: dizionario liberato in caso di errore, canali duplicati ammessi (#10)
-----------------------------------------------------------------------------}

unit vmRedis.PubSub;

interface

uses
  System.SysUtils, System.Classes, System.Generics.Collections,
  vmRedis.Types,
  vmRedis.Response,
  vmRedis.Protocol,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Registry,
  vmRedis.Connection.Config;

type
  // Record che rappresenta un messaggio Pub/Sub
  TvmRedisPubSubMessage = record
    MessageType: TvmRedisMessageType;
    Channel: string;
    Pattern: string;   // solo per PMESSAGE
    Payload: string;
    SubscriptionCount: Integer;  // solo per (P)SUBSCRIBE/(P)UNSUBSCRIBE
  end;

  // Callback per la gestione dei messaggi
  TvmRedisMessageCallback = reference to procedure(const aMessage: TvmRedisPubSubMessage);

  // Interfaccia per il subscriber
  IvmRedisPubSubClient = interface(IInterface)
  ['{CFA6A9B3-6106-41DD-9107-9684997B1D1C}']
    procedure Connect;
    procedure Disconnect;
    function  IsConnected: Boolean;

    procedure Subscribe(const aChannels: array of string; aCallback: TvmRedisMessageCallback);
    procedure Unsubscribe(const aChannels: array of string);
    procedure PSubscribe(const aPatterns: array of string; aCallback: TvmRedisMessageCallback);
    procedure PUnsubscribe(const aPatterns: array of string);

    procedure StartListening;
    procedure StopListening;

    function  GetIsListening: Boolean;
    property  IsListening: Boolean read GetIsListening;
  end;

  // Interfaccia per il publisher
  IvmRedisPubSubPublisher = interface(IInterface)
  ['{8455FF49-CBED-4370-AC08-82E2279A9727}']
    procedure Connect;
    procedure Disconnect;
    function  IsConnected: Boolean;

    function  Publish(const aChannel, aMessage: string): Integer;
    function  PubSubChannels(const aPattern: string = ''): TArray<string>;
    function  PubSubNumSub(const aChannels: array of string): TDictionary<string, Integer>;
    function  PubSubNumPat: Integer;
  end;

  // Implementazione Subscriber
  TvmRedisPubSubClient = class(TInterfacedObject, IvmRedisPubSubClient)
  strict private
    FTransport: IvmRedisTransport;
    FParser: TvmRedisProtocolParser;
    FConfig: TvmRedisConnectionConfig;
    FLogger: IvmRedisLogger;
    FCallback: TvmRedisMessageCallback;
    FIsListening: Boolean;
    FStopRequested: Boolean;
    FSubscribedChannels: TList<string>;
    FSubscribedPatterns: TList<string>;

    function  ParsePubSubMessage(aResponse: IvmRedisResponse): TvmRedisPubSubMessage;
    procedure SendCommand(const aParts: array of string);
    procedure ProcessMessage(const aMessage: TvmRedisPubSubMessage);
  private
    procedure Connect;
    procedure Disconnect;
    function  IsConnected: Boolean;
    procedure Subscribe(const aChannels: array of string; aCallback: TvmRedisMessageCallback);
    procedure Unsubscribe(const aChannels: array of string);
    procedure PSubscribe(const aPatterns: array of string; aCallback: TvmRedisMessageCallback);
    procedure PUnsubscribe(const aPatterns: array of string);
    procedure StartListening;
    procedure StopListening;
    function  GetIsListening: Boolean;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; const aProvider:  string = 'synapse');
    destructor Destroy; override;

    property IsListening: Boolean read GetIsListening;
  end;

  // Implementazione Publisher
  TvmRedisPubSubPublisher = class(TInterfacedObject, IvmRedisPubSubPublisher)
  strict private
    FTransport: IvmRedisTransport;
    FParser: TvmRedisProtocolParser;
    FConfig: TvmRedisConnectionConfig;
    FLogger: IvmRedisLogger;

    function ExecuteAndParse(const aParts: array of string): IvmRedisResponse;
    function ResponseToStringArray(aResponse: IvmRedisResponse): TArray<string>;
  private
    procedure Connect;
    procedure Disconnect;
    function  IsConnected: Boolean;
    function  Publish(const aChannel, aMessage: string): Integer;
    function  PubSubChannels(const aPattern: string = ''): TArray<string>;
    function  PubSubNumSub(const aChannels: array of string): TDictionary<string, Integer>;
    function  PubSubNumPat: Integer;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; const aProvider: string = 'synapse');
    destructor Destroy; override;
  end;

  // Thread per ascolto asincrono
  TvmRedisPubSubListenerThread = class(TThread)
  private
    FClient: IvmRedisPubSubClient;
  protected
    procedure Execute; override;
  public
    constructor Create(aClient: IvmRedisPubSubClient);
  end;

implementation

uses
  System.StrUtils;

{ TvmRedisPubSubClient }

constructor TvmRedisPubSubClient.Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger; const aProvider: string);
begin
  inherited Create;
  FConfig := aConfig;
  FLogger := aLogger;
  FTransport := TvmRedisTransportRegistry.Acquire(aProvider, aConfig, aLogger);
  FParser := TvmRedisProtocolParser.Create(FTransport);
  FIsListening := False;
  FStopRequested := False;
  FSubscribedChannels := TList<string>.Create;
  FSubscribedPatterns := TList<string>.Create;
end;

destructor TvmRedisPubSubClient.Destroy;
begin
  StopListening;
  Disconnect;
  FreeAndNil(FSubscribedPatterns);
  FreeAndNil(FSubscribedChannels);
  FreeAndNil(FParser);
  inherited;
end;

procedure TvmRedisPubSubClient.Connect;
begin
  FTransport.Connect;
  if Assigned(FLogger) then FLogger.LogInfo('PubSub Client connesso');
end;

procedure TvmRedisPubSubClient.Disconnect;
begin
  StopListening;
  FTransport.Disconnect;
  if Assigned(FLogger) then 
    FLogger.LogInfo('PubSub Client disconnesso');
end;

function TvmRedisPubSubClient.IsConnected: Boolean;
begin 
  Result := FTransport.IsConnected; 
end;

procedure TvmRedisPubSubClient.SendCommand(const aParts: array of string);
begin
  if not IsConnected then 
    raise EvmRedisConnectionException.Create('Client non connesso');
  FTransport.SendCommand(aParts);
end;

procedure TvmRedisPubSubClient.Subscribe(const aChannels: array of string; aCallback: TvmRedisMessageCallback);
begin
  if Length(aChannels) = 0 then 
    raise EvmRedisValidationException.Create('Specificare almeno un canale');
  FCallback := aCallback;
  var lCmd := TList<string>.Create;
  try
    lCmd.Add('SUBSCRIBE');
    for var I := 0 to High(aChannels) do
    begin
      lCmd.Add(aChannels[I]);
      if FSubscribedChannels.IndexOf(aChannels[I]) = -1 then
        FSubscribedChannels.Add(aChannels[I]);
    end;
    SendCommand(lCmd.ToArray);
    if Assigned(FLogger) then 
      FLogger.LogInfo(Format('Sottoscritto a %d canali', [Length(aChannels)]));
  finally 
    FreeAndNil(lCmd); 
  end;
end;

procedure TvmRedisPubSubClient.Unsubscribe(const aChannels: array of string);
begin
  var lCmd := TList<string>.Create;
  try
    lCmd.Add('UNSUBSCRIBE');
    if Length(aChannels) = 0 then
      FSubscribedChannels.Clear
    else
      for var I := 0 to High(aChannels) do
      begin
        lCmd.Add(aChannels[I]);
        FSubscribedChannels.Remove(aChannels[I]);
      end;
    SendCommand(lCmd.ToArray);
    if Assigned(FLogger) then 
      FLogger.LogInfo('Unsubscribe completato');
  finally 
    FreeAndNil(lCmd); 
  end;
end;

procedure TvmRedisPubSubClient.PSubscribe(const aPatterns: array of string; aCallback: TvmRedisMessageCallback);
begin
  if Length(aPatterns) = 0 then 
    raise EvmRedisValidationException.Create('Specificare almeno un pattern');
  FCallback := aCallback;
  var lCmd := TList<string>.Create;
  try
    lCmd.Add('PSUBSCRIBE');
    for var I := 0 to High(aPatterns) do
    begin
      lCmd.Add(aPatterns[I]);
      if FSubscribedPatterns.IndexOf(aPatterns[I]) = -1 then
        FSubscribedPatterns.Add(aPatterns[I]);
    end;
    SendCommand(lCmd.ToArray);
    if Assigned(FLogger) then 
      FLogger.LogInfo(Format('Sottoscritto a %d pattern', [Length(aPatterns)]));
  finally 
    FreeAndNil(lCmd); 
  end;
end;

procedure TvmRedisPubSubClient.PUnsubscribe(const aPatterns: array of string);
begin
  var lCmd := TList<string>.Create;
  try
    lCmd.Add('PUNSUBSCRIBE');
    if Length(aPatterns) = 0 then
      FSubscribedPatterns.Clear
    else
      for var I := 0 to High(aPatterns) do
      begin
        lCmd.Add(aPatterns[I]);
        FSubscribedPatterns.Remove(aPatterns[I]);
      end;
    SendCommand(lCmd.ToArray);
    if Assigned(FLogger) then 
      FLogger.LogInfo('PUnsubscribe completato');
  finally 
    FreeAndNil(lCmd); 
  end;
end;

function TvmRedisPubSubClient.ParsePubSubMessage(aResponse: IvmRedisResponse): TvmRedisPubSubMessage;
var
  lItems: TArray<IvmRedisResponse>;
  lItemCount: Integer;
begin
  lItems := aResponse.AsArray;
  lItemCount := Length(lItems);
  if lItemCount < 2 then
    raise EvmRedisProtocolException.Create('Formato messaggio Pub/Sub non valido');

  FillChar(Result, SizeOf(Result), 0);
  Result.MessageType := TvmRedisMessageType.FromString(lItems[0].AsString.ToLower);

  case Result.MessageType of
    rmtMessage:
      if lItemCount >= 3 then
      begin
        Result.Channel := lItems[1].AsString;
        Result.Payload := lItems[2].AsString;
      end;
    rmtPMessage:
      if lItemCount >= 4 then
      begin
        Result.Pattern := lItems[1].AsString;
        Result.Channel := lItems[2].AsString;
        Result.Payload := lItems[3].AsString;
      end;
    rmtSubscribe, rmtUnsubscribe:
      if lItemCount >= 3 then
      begin
        Result.Channel := lItems[1].AsString;
        Result.SubscriptionCount := lItems[2].AsInteger;
      end;
    rmtPSubscribe, rmtPUnsubscribe:
      if lItemCount >= 3 then
      begin
        Result.Pattern := lItems[1].AsString;
        Result.SubscriptionCount := lItems[2].AsInteger;
      end;
  end;
end;

procedure TvmRedisPubSubClient.ProcessMessage(const aMessage: TvmRedisPubSubMessage);
begin
  if Assigned(FCallback) then
    try
      FCallback(aMessage);
    except
      on E: Exception do
        if Assigned(FLogger) then 
          FLogger.LogError('Errore nel callback: ' + E.Message);
    end;
end;

procedure TvmRedisPubSubClient.StartListening;
begin
  if FIsListening then 
    Exit;
  if not IsConnected then 
    raise EvmRedisConnectionException.Create('Client non connesso');

  FIsListening := True;
  FStopRequested := False;
  if Assigned(FLogger) then 
    FLogger.LogInfo('Avvio ascolto messaggi Pub/Sub...');

  try
    while FIsListening and (not FStopRequested) do
    begin
      try
        var lResponse := FParser.Parse;
        if not lResponse.IsNull then
          ProcessMessage(ParsePubSubMessage(lResponse));
      except
        on E: Exception do
        begin
          if Assigned(FLogger) then 
            FLogger.LogError('Errore durante la ricezione: ' + E.Message);
          if not IsConnected then 
          begin 
            FIsListening := False; 
            Break; 
          end;
        end;
      end;
    end;
  finally
    FIsListening := False;
    if Assigned(FLogger) then 
      FLogger.LogInfo('Ascolto messaggi Pub/Sub terminato');
  end;
end;

procedure TvmRedisPubSubClient.StopListening;
begin
  FStopRequested := True;
  FIsListening := False;
end;

function TvmRedisPubSubClient.GetIsListening: Boolean;
begin 
  Result := FIsListening; 
end;

{ TvmRedisPubSubPublisher }

constructor TvmRedisPubSubPublisher.Create(const aConfig:   TvmRedisConnectionConfig; aLogger: IvmRedisLogger; const aProvider: string);
begin
  inherited Create;
  FConfig := aConfig;
  FLogger := aLogger;
  FTransport := TvmRedisTransportRegistry.Acquire(aProvider, aConfig, aLogger);
  FParser := TvmRedisProtocolParser.Create(FTransport);
end;

destructor TvmRedisPubSubPublisher.Destroy;
begin
  Disconnect;
  FreeAndNil(FParser);
  inherited;
end;

procedure TvmRedisPubSubPublisher.Connect;
begin
  FTransport.Connect;
  if Assigned(FLogger) then 
    FLogger.LogInfo('Publisher connesso');
end;

procedure TvmRedisPubSubPublisher.Disconnect;
begin
  FTransport.Disconnect;
  if Assigned(FLogger) then 
    FLogger.LogInfo('Publisher disconnesso');
end;

function TvmRedisPubSubPublisher.IsConnected: Boolean;
begin 
  Result := FTransport.IsConnected; 
end;

function TvmRedisPubSubPublisher.ExecuteAndParse(const aParts: array of string): IvmRedisResponse;
begin
  if not IsConnected then 
    raise EvmRedisConnectionException.Create('Publisher non connesso');
  FTransport.SendCommand(aParts);
  Result := FParser.Parse;
  if Result.IsError then 
    raise EvmRedisCommandException.Create(Result.GetErrorMessage);
end;

function TvmRedisPubSubPublisher.ResponseToStringArray(aResponse: IvmRedisResponse): TArray<string>; 
var 
  lItems: TArray<IvmRedisResponse>;
begin
  if aResponse.IsNull then 
  begin 
    SetLength(Result, 0); 
    Exit; 
  end;
  lItems := aResponse.AsArray;
  SetLength(Result, Length(lItems));
  for var I := 0 to High(lItems) do 
    Result[I] := lItems[I].AsString;
end;

function TvmRedisPubSubPublisher.Publish(const aChannel, aMessage: string): Integer;
begin
  if aChannel.Trim = '' then 
    raise EvmRedisValidationException.Create('Il canale non può essere vuoto');
  Result := ExecuteAndParse(['PUBLISH', aChannel, aMessage]).AsInteger;
  if Assigned(FLogger) then 
    FLogger.LogInfo(Format('Pubblicato su "%s": %d subscriber', [aChannel, Result]));
end;

function TvmRedisPubSubPublisher.PubSubChannels(const aPattern: string): TArray<string>;
begin
  if aPattern = '' then
    Result := ResponseToStringArray(ExecuteAndParse(['PUBSUB', 'CHANNELS']))
  else
    Result := ResponseToStringArray(ExecuteAndParse(['PUBSUB', 'CHANNELS', aPattern]));
end;

function TvmRedisPubSubPublisher.PubSubNumSub(const aChannels: array of string): TDictionary<string, Integer>;
begin
  Result := TDictionary<string, Integer>.Create;
  try
    var lCmd := TList<string>.Create;
    try
      lCmd.Add('PUBSUB'); 
      lCmd.Add('NUMSUB');
      for var I := 0 to High(aChannels) do 
        lCmd.Add(aChannels[I]);
      var lItems := ExecuteAndParse(lCmd.ToArray).AsArray;
      var J := 0;
      while J < Length(lItems) - 1 do
      begin
        Result.AddOrSetValue(lItems[J].AsString, lItems[J + 1].AsInteger);
        Inc(J, 2);
      end;
    finally 
      lCmd.Free; 
    end;
  except
    Result.Free;
    raise;
  end;
end;

function TvmRedisPubSubPublisher.PubSubNumPat: Integer;
begin 
  Result := ExecuteAndParse(['PUBSUB', 'NUMPAT']).AsInteger; 
end;

{ TvmRedisPubSubListenerThread }

constructor TvmRedisPubSubListenerThread.Create(aClient: IvmRedisPubSubClient);
begin
  inherited Create(True);
  FreeOnTerminate := False;
  FClient := aClient;
end;

procedure TvmRedisPubSubListenerThread.Execute;
begin
  if Assigned(FClient) then 
    FClient.StartListening;
end;

end.
