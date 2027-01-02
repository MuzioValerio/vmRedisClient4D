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
 - Updated:   29/12/2026 - il listener aspetta i messaggi con WaitForData: il
   silenzio oltre ReadTimeout non termina più l'ascolto, e StopListening viene
   recepito entro LISTEN_POLL_MS (#5). Disconnect aspetta la fine
   dell'ascolto prima di chiudere il socket (parte di #19)
 - Updated:   29/12/2026 - una risposta malformata chiude la connessione (#17)
 - Updated:   29/12/2026 - un callback per canale e uno per pattern; con l'ascolto
   attivo solo il listener usa il socket e gli altri thread accodano i comandi;
   Connect ripristina le sottoscrizioni dopo una caduta; AutoReconnect e
   OnConnectionState; il listener si ferma da solo con Terminate e Free (#19)
-----------------------------------------------------------------------------}

unit vmRedis.PubSub;

interface

uses
  System.SysUtils, System.Classes, System.SyncObjs, System.Generics.Collections,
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

  // Cambi di stato della connessione rilevati durante l'ascolto
  TvmRedisPubSubConnectionState = (
    rcsLost,          // connessione caduta: con AutoReconnect = False l'ascolto termina
    rcsReconnected    // riconnesso, e sottoscrizioni inviate di nuovo
  );

  // aError è valorizzato solo con rcsLost. Viene chiamato dal thread del listener
  TvmRedisConnectionStateCallback = reference to procedure(aState: TvmRedisPubSubConnectionState; const aError: string);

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

    // Se True, quando la connessione cade il listener riprova finché non riesce
    // o finché non viene fermato, poi ripristina le sottoscrizioni. I messaggi
    // pubblicati nel frattempo sono persi. Default False
    function  GetAutoReconnect: Boolean;
    procedure SetAutoReconnect(const aValue: Boolean);
    property  AutoReconnect: Boolean read GetAutoReconnect write SetAutoReconnect;

    function  GetOnConnectionState: TvmRedisConnectionStateCallback;
    procedure SetOnConnectionState(const aValue: TvmRedisConnectionStateCallback);
    property  OnConnectionState: TvmRedisConnectionStateCallback read GetOnConnectionState write SetOnConnectionState;
  end;

  // Uso interno, tra TvmRedisPubSubListenerThread e il client: il thread prende
  // il token alla creazione, così uno StopListening arrivato prima che l'ascolto
  // sia davvero partito non va perso
  IvmRedisPubSubListenerHost = interface(IInterface)
  ['{5D0C6B0E-3C1B-4E53-9B0B-6A4C2F0D7E19}']
    function  NewListenToken: Integer;
    procedure Listen(aToken: Integer);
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
  TvmRedisPubSubClient = class(TInterfacedObject, IvmRedisPubSubClient, IvmRedisPubSubListenerHost)
  strict private
    const
      // Ogni quanto il listener controlla se deve fermarsi o inviare comandi
      LISTEN_POLL_MS = 100;
      // Attesa massima della fine dell'ascolto in Disconnect
      LISTEN_STOP_TIMEOUT_MS = 5000;
      // Attesa tra i tentativi di riconnessione: raddoppia ogni volta
      RECONNECT_MIN_DELAY_MS = 500;
      RECONNECT_MAX_DELAY_MS = 30000;
    type
      TSubscription = record
        Callback: TvmRedisMessageCallback;
        Removing: Boolean;   // Unsubscribe richiesto, conferma non ancora arrivata
      end;
      TSubscriptions = TDictionary<string, TSubscription>;
  strict private
    // Protegge tutti i campi condivisi con il listener. I callback vengono
    // chiamati sempre fuori dal lock
    FLock: TCriticalSection;
    FTransport: IvmRedisTransport;
    FParser: TvmRedisProtocolParser;
    FConfig: TvmRedisConnectionConfig;
    FLogger: IvmRedisLogger;
    FProvider: string;

    FChannels: TSubscriptions;
    FPatterns: TSubscriptions;
    // Comandi che il listener deve inviare: con l'ascolto attivo è l'unico
    // thread che usa il socket
    FPending: TQueue<TArray<string>>;

    FListenerActive: Boolean;
    FListenerToken: Integer;
    FListenerThreadId: TThreadID;
    FListenerDone: TEvent;   // segnalato quando nessun ascolto è in corso
    // Aumenta a ogni StopListening: un ascolto si ferma quando il valore non è
    // più quello del suo token
    FStopCount: Integer;

    FAutoReconnect: Boolean;
    FOnConnectionState: TvmRedisConnectionStateCallback;

    function  CurrentTransport: IvmRedisTransport;
    function  ParsePubSubMessage(aResponse: IvmRedisResponse): TvmRedisPubSubMessage;
    procedure AddSubscriptions(const aCommand: string; const aNames: array of string; aList: TSubscriptions; const aCallback: TvmRedisMessageCallback);
    procedure RemoveSubscriptions(const aCommand: string; const aNames: array of string; aList: TSubscriptions);
    procedure CheckCanSend;
    procedure SendOrQueue(const aParts: TArray<string>);
    procedure SendPending;
    function  RestoreCommands: TArray<TArray<string>>;
    function  FindCallback(const aMessage: TvmRedisPubSubMessage): TvmRedisMessageCallback;
    procedure ProcessMessage(const aMessage: TvmRedisPubSubMessage);
    procedure ReceiveMessage;
    function  ReadResponse: IvmRedisResponse;
    procedure WaitListenerDone;
    function  StopRequested(aToken: Integer): Boolean;
    function  WaitBeforeRetry(aToken, aDelayMs: Integer): Boolean;
    function  TryReconnect(aToken: Integer): Boolean;
    function  RecoverConnection(aToken: Integer; const aError: string): Boolean;
    procedure NotifyState(aState: TvmRedisPubSubConnectionState; const aError: string);
    procedure LogInfo(const aText: string);
    procedure LogError(const aText: string);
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
    function  GetAutoReconnect: Boolean;
    procedure SetAutoReconnect(const aValue: Boolean);
    function  GetOnConnectionState: TvmRedisConnectionStateCallback;
    procedure SetOnConnectionState(const aValue: TvmRedisConnectionStateCallback);
    { IvmRedisPubSubListenerHost }
    function  NewListenToken: Integer;
    procedure Listen(aToken: Integer);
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
    FHost: IvmRedisPubSubListenerHost;   // nil se il client non è TvmRedisPubSubClient
    FToken: Integer;
  protected
    procedure Execute; override;
    // Terminate e Free fermano l'ascolto: prima Free aspettava per sempre
    procedure TerminatedSet; override;
  public
    constructor Create(aClient: IvmRedisPubSubClient);
  end;

implementation

uses
  System.Math;

{ TvmRedisPubSubClient }

constructor TvmRedisPubSubClient.Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger; const aProvider: string);
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FListenerDone := TEvent.Create(nil, True, True, '');
  FChannels := TSubscriptions.Create;
  FPatterns := TSubscriptions.Create;
  FPending := TQueue<TArray<string>>.Create;

  FConfig := aConfig;
  FLogger := aLogger;
  FProvider := aProvider;

  FTransport := TvmRedisTransportRegistry.Acquire(aProvider, aConfig, aLogger);
  FParser := TvmRedisProtocolParser.Create(FTransport);
end;

destructor TvmRedisPubSubClient.Destroy;
begin
  // Costruttore fallito (per esempio provider non registrato)
  if Assigned(FTransport) then
    Disconnect;

  FreeAndNil(FParser);
  FreeAndNil(FPending);
  FreeAndNil(FPatterns);
  FreeAndNil(FChannels);
  FreeAndNil(FListenerDone);
  FreeAndNil(FLock);
  inherited;
end;

procedure TvmRedisPubSubClient.LogInfo(const aText: string);
begin
  if Assigned(FLogger) then
    FLogger.LogInfo(aText);
end;

procedure TvmRedisPubSubClient.LogError(const aText: string);
begin
  if Assigned(FLogger) then
    FLogger.LogError(aText);
end;

// ---------------------------------------------------------------------------
// Connessione
// ---------------------------------------------------------------------------

function TvmRedisPubSubClient.CurrentTransport: IvmRedisTransport;
begin
  // La riconnessione sostituisce FTransport da un altro thread
  FLock.Enter;
  try
    Result := FTransport;
  finally
    FLock.Leave;
  end;
end;

function TvmRedisPubSubClient.IsConnected: Boolean;
begin
  Result := CurrentTransport.IsConnected;
end;

procedure TvmRedisPubSubClient.Connect;
begin
  if IsConnected then
    Exit;

  // Il listener si sta già riconnettendo
  if FAutoReconnect and GetIsListening then
    Exit;

  WaitListenerDone;

  CurrentTransport.Connect;

  // Dopo una caduta le sottoscrizioni sono ancora in elenco: si ripristinano
  FLock.Enter;
  try
    for var lCommand in RestoreCommands do
      FTransport.SendCommand(lCommand);
  finally
    FLock.Leave;
  end;

  LogInfo('PubSub Client connesso');
end;

procedure TvmRedisPubSubClient.WaitListenerDone;
begin
  // Disconnect chiamato da un callback: il thread è quello del listener, che
  // esce dal ciclo appena il callback ritorna
  if TThread.CurrentThread.ThreadID = FListenerThreadId then
    Exit;

  // Attesa limitata: un callback fermo su TThread.Synchronize aspetterebbe
  // proprio questo thread
  if (FListenerDone.WaitFor(LISTEN_STOP_TIMEOUT_MS) <> wrSignaled) and Assigned(FLogger) then
    FLogger.LogWarning('Il listener Pub/Sub non si è fermato in tempo');
end;

procedure TvmRedisPubSubClient.Disconnect;
begin
  StopListening;

  // Il socket non va chiuso mentre il listener lo sta leggendo
  WaitListenerDone;

  CurrentTransport.Disconnect;

  // Chiusura voluta: un Connect successivo riparte senza sottoscrizioni
  FLock.Enter;
  try
    FChannels.Clear;
    FPatterns.Clear;
    FPending.Clear;
  finally
    FLock.Leave;
  end;

  LogInfo('PubSub Client disconnesso');
end;

// ---------------------------------------------------------------------------
// Sottoscrizioni
// ---------------------------------------------------------------------------

procedure TvmRedisPubSubClient.CheckCanSend;
begin
  // Con l'ascolto attivo il comando viene accodato, anche mentre il listener si
  // sta riconnettendo
  if (not FListenerActive) and (not FTransport.IsConnected) then
    raise EvmRedisConnectionException.Create('Client non connesso');
end;

procedure TvmRedisPubSubClient.SendOrQueue(const aParts: TArray<string>);
begin
  if FListenerActive then
    FPending.Enqueue(aParts)
  else
    FTransport.SendCommand(aParts);
end;

procedure TvmRedisPubSubClient.SendPending;
begin
  FLock.Enter;
  try
    while FPending.Count > 0 do
    begin
      // La variabile serve: passando Dequeue direttamente a un open array il
      // compilatore lo chiama due volte
      var lCommand := FPending.Dequeue;
      FTransport.SendCommand(lCommand);
    end;
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.AddSubscriptions(const aCommand: string; const aNames: array of string;
  aList: TSubscriptions; const aCallback: TvmRedisMessageCallback);
var
  lItem: TSubscription;
  lCommand: TArray<string>;
begin
  lItem.Callback := aCallback;
  lItem.Removing := False;
  lCommand := [aCommand];

  FLock.Enter;
  try
    CheckCanSend;

    // Prima dell'invio: il callback deve esserci già quando arriva la conferma
    for var I := 0 to High(aNames) do
    begin
      aList.AddOrSetValue(aNames[I], lItem);
      lCommand := lCommand + [aNames[I]];
    end;

    SendOrQueue(lCommand);
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.RemoveSubscriptions(const aCommand: string; const aNames: array of string; aList: TSubscriptions);
var
  lItem: TSubscription;
  lNames: TArray<string>;
  lCommand: TArray<string>;
begin
  lCommand := [aCommand];

  FLock.Enter;
  try
    CheckCanSend;

    // Senza nomi Redis annulla tutte le sottoscrizioni di quel tipo
    if Length(aNames) = 0 then
      lNames := aList.Keys.ToArray
    else
    begin
      for var I := 0 to High(aNames) do
        lNames := lNames + [aNames[I]];

      lCommand := lCommand + lNames;
    end;

    // Il callback resta fino alla conferma, che va consegnata a lui
    for var lName in lNames do
      if aList.TryGetValue(lName, lItem) then
      begin
        lItem.Removing := True;
        aList[lName] := lItem;
      end;

    SendOrQueue(lCommand);
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.Subscribe(const aChannels: array of string; aCallback: TvmRedisMessageCallback);
begin
  if Length(aChannels) = 0 then
    raise EvmRedisValidationException.Create('Specificare almeno un canale');

  AddSubscriptions('SUBSCRIBE', aChannels, FChannels, aCallback);
  LogInfo(Format('Sottoscrizione a %d canali richiesta', [Length(aChannels)]));
end;

procedure TvmRedisPubSubClient.Unsubscribe(const aChannels: array of string);
begin
  RemoveSubscriptions('UNSUBSCRIBE', aChannels, FChannels);
  LogInfo('Unsubscribe richiesto');
end;

procedure TvmRedisPubSubClient.PSubscribe(const aPatterns: array of string; aCallback: TvmRedisMessageCallback);
begin
  if Length(aPatterns) = 0 then
    raise EvmRedisValidationException.Create('Specificare almeno un pattern');

  AddSubscriptions('PSUBSCRIBE', aPatterns, FPatterns, aCallback);
  LogInfo(Format('Sottoscrizione a %d pattern richiesta', [Length(aPatterns)]));
end;

procedure TvmRedisPubSubClient.PUnsubscribe(const aPatterns: array of string);
begin
  RemoveSubscriptions('PUNSUBSCRIBE', aPatterns, FPatterns);
  LogInfo('PUnsubscribe richiesto');
end;

// Da chiamare con il lock preso, su una connessione appena aperta: comandi che
// ripristinano le sottoscrizioni. La coda si svuota perché l'elenco contiene
// già l'effetto dei comandi in attesa
function TvmRedisPubSubClient.RestoreCommands: TArray<TArray<string>>;

  procedure AddCommand(const aCommand: string; aList: TSubscriptions);
  begin
    var lCommand: TArray<string> := [aCommand];

    for var lName in aList.Keys.ToArray do
      if aList[lName].Removing then
        aList.Remove(lName)
      else
        lCommand := lCommand + [lName];

    if Length(lCommand) > 1 then
      Result := Result + [lCommand];
  end;

begin
  Result := nil;
  FPending.Clear;

  AddCommand('SUBSCRIBE', FChannels);
  AddCommand('PSUBSCRIBE', FPatterns);
end;

// ---------------------------------------------------------------------------
// Messaggi
// ---------------------------------------------------------------------------

function TvmRedisPubSubClient.ParsePubSubMessage(aResponse: IvmRedisResponse): TvmRedisPubSubMessage;
var
  lItems: TArray<IvmRedisResponse>;
  lItemCount: Integer;
begin
  lItems := aResponse.AsArray;
  lItemCount := Length(lItems);
  if lItemCount < 2 then
    raise EvmRedisProtocolException.Create('Formato messaggio Pub/Sub non valido');

  Result := Default(TvmRedisPubSubMessage);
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

function TvmRedisPubSubClient.FindCallback(const aMessage: TvmRedisPubSubMessage): TvmRedisMessageCallback;
var
  lItem: TSubscription;
  lList: TSubscriptions;
  lName: string;
begin
  Result := nil;

  if aMessage.MessageType in [rmtMessage, rmtSubscribe, rmtUnsubscribe] then
  begin
    lList := FChannels;
    lName := aMessage.Channel;
  end
  else
  begin
    lList := FPatterns;
    lName := aMessage.Pattern;
  end;

  FLock.Enter;
  try
    if not lList.TryGetValue(lName, lItem) then
      Exit;

    Result := lItem.Callback;

    // Removing è False se nel frattempo il canale è stato risottoscritto
    if lItem.Removing and (aMessage.MessageType in [rmtUnsubscribe, rmtPUnsubscribe]) then
      lList.Remove(lName);
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.ProcessMessage(const aMessage: TvmRedisPubSubMessage);
begin
  var lCallback := FindCallback(aMessage);
  if not Assigned(lCallback) then
    Exit;

  try
    lCallback(aMessage);
  except
    on E: Exception do
      LogError('Errore nel callback: ' + E.Message);
  end;
end;

function TvmRedisPubSubClient.ReadResponse: IvmRedisResponse;
begin
  try
    Result := FParser.Parse;
  except
    on E: EvmRedisProtocolException do
    begin
      // Non si sa dove comincia il messaggio successivo
      CurrentTransport.Disconnect;
      raise;
    end;
  end;
end;

procedure TvmRedisPubSubClient.ReceiveMessage;
begin
  // Nessun messaggio non è un errore: si torna a controllare lo stop
  if not CurrentTransport.WaitForData(LISTEN_POLL_MS) then
    Exit;

  var lResponse := ReadResponse;
  if not lResponse.IsNull then
    ProcessMessage(ParsePubSubMessage(lResponse));
end;

// ---------------------------------------------------------------------------
// Ascolto
// ---------------------------------------------------------------------------

function TvmRedisPubSubClient.NewListenToken: Integer;
begin
  Result := FStopCount;
end;

function TvmRedisPubSubClient.StopRequested(aToken: Integer): Boolean;
begin
  Result := FStopCount <> aToken;
end;

procedure TvmRedisPubSubClient.StartListening;
begin
  Listen(NewListenToken);
end;

procedure TvmRedisPubSubClient.StopListening;
begin
  TInterlocked.Increment(FStopCount);
end;

function TvmRedisPubSubClient.GetIsListening: Boolean;
begin
  FLock.Enter;
  try
    Result := FListenerActive and (not StopRequested(FListenerToken));
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.Listen(aToken: Integer);
begin
  // Fermato prima ancora di partire
  if StopRequested(aToken) then
    Exit;

  if GetIsListening or (TThread.CurrentThread.ThreadID = FListenerThreadId) then
    Exit;

  if (not FAutoReconnect) and (not IsConnected) then
    raise EvmRedisConnectionException.Create('Client non connesso');

  // Un ascolto precedente può essere ancora in chiusura su un altro thread
  WaitListenerDone;

  FLock.Enter;
  try
    if FListenerActive then
      Exit;

    FListenerActive := True;
    FListenerToken := aToken;
    FListenerThreadId := TThread.CurrentThread.ThreadID;
    FListenerDone.ResetEvent;
  finally
    FLock.Leave;
  end;

  LogInfo('Avvio ascolto messaggi Pub/Sub...');

  var lError := '';
  try
    while not StopRequested(aToken) do
    begin
      if (not IsConnected) and (not RecoverConnection(aToken, lError)) then
        Break;

      try
        SendPending;
        ReceiveMessage;
      except
        on E: Exception do
        begin
          lError := E.Message;
          LogError('Errore durante la ricezione: ' + lError);
        end;
      end;
    end;
  finally
    FLock.Enter;
    try
      // Comandi arrivati dopo lo stop. Se la connessione è caduta ci pensa
      // Connect a ripristinare le sottoscrizioni
      try
        if FTransport.IsConnected then
          SendPending;
      except
        on E: Exception do
          LogError('Errore durante l''invio: ' + E.Message);
      end;

      FPending.Clear;
      FListenerActive := False;
      FListenerThreadId := 0;
      FListenerDone.SetEvent;
    finally
      FLock.Leave;
    end;

    LogInfo('Ascolto messaggi Pub/Sub terminato');
  end;
end;

// ---------------------------------------------------------------------------
// Riconnessione
// ---------------------------------------------------------------------------

function TvmRedisPubSubClient.GetAutoReconnect: Boolean;
begin
  Result := FAutoReconnect;
end;

procedure TvmRedisPubSubClient.SetAutoReconnect(const aValue: Boolean);
begin
  FAutoReconnect := aValue;
end;

function TvmRedisPubSubClient.GetOnConnectionState: TvmRedisConnectionStateCallback;
begin
  FLock.Enter;
  try
    Result := FOnConnectionState;
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.SetOnConnectionState(const aValue: TvmRedisConnectionStateCallback);
begin
  FLock.Enter;
  try
    FOnConnectionState := aValue;
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisPubSubClient.NotifyState(aState: TvmRedisPubSubConnectionState; const aError: string);
begin
  var lCallback := GetOnConnectionState();
  if not Assigned(lCallback) then
    Exit;

  try
    lCallback(aState, aError);
  except
    on E: Exception do
      LogError('Errore nel callback OnConnectionState: ' + E.Message);
  end;
end;

// Attesa interrompibile. False se nel frattempo è stato chiesto lo stop
function TvmRedisPubSubClient.WaitBeforeRetry(aToken, aDelayMs: Integer): Boolean;
begin
  while (aDelayMs > 0) and (not StopRequested(aToken)) do
  begin
    Sleep(Min(aDelayMs, LISTEN_POLL_MS));
    Dec(aDelayMs, LISTEN_POLL_MS);
  end;

  Result := not StopRequested(aToken);
end;

// Un solo tentativo, su un transport nuovo: se Disconnect smette di aspettare
// il listener, non chiude un socket che si sta ancora connettendo
function TvmRedisPubSubClient.TryReconnect(aToken: Integer): Boolean;
var
  lCommands: TArray<TArray<string>>;
begin
  Result := False;

  // Le attese tra i tentativi le gestisce RecoverConnection, che si può fermare
  var lConfig := FConfig;
  lConfig.MaxRetries := 0;

  try
    var lTransport := TvmRedisTransportRegistry.Acquire(FProvider, lConfig, FLogger);
    lTransport.Connect;

    FLock.Enter;
    try
      if StopRequested(aToken) then
        Exit;

      FTransport := lTransport;
      FreeAndNil(FParser);
      FParser := TvmRedisProtocolParser.Create(lTransport);

      lCommands := RestoreCommands;
      for var lCommand in lCommands do
        lTransport.SendCommand(lCommand);
    finally
      FLock.Leave;
    end;

    Result := True;
  except
    on E: Exception do
      LogError('Riconnessione Pub/Sub fallita: ' + E.Message);
  end;
end;

// La connessione è caduta. True se l'ascolto può continuare
function TvmRedisPubSubClient.RecoverConnection(aToken: Integer; const aError: string): Boolean;
begin
  NotifyState(rcsLost, aError);

  var lDelay := RECONNECT_MIN_DELAY_MS;

  while FAutoReconnect and (not StopRequested(aToken)) do
  begin
    if TryReconnect(aToken) then
    begin
      LogInfo('PubSub Client riconnesso');
      NotifyState(rcsReconnected, '');
      Exit(True);
    end;

    if not WaitBeforeRetry(aToken, lDelay) then
      Break;

    lDelay := Min(lDelay * 2, RECONNECT_MAX_DELAY_MS);
  end;

  // Il callback può aver chiamato Connect da sé
  Result := (not StopRequested(aToken)) and IsConnected;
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
  // Costruttore fallito (per esempio provider non registrato)
  if Assigned(FTransport) then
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
  try
    Result := FParser.Parse;
  except
    on E: EvmRedisProtocolException do
    begin
      FTransport.Disconnect;
      raise;
    end;
  end;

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

  if Supports(aClient, IvmRedisPubSubListenerHost, FHost) then
    FToken := FHost.NewListenToken;
end;

procedure TvmRedisPubSubListenerThread.TerminatedSet;
begin
  inherited;

  if Assigned(FClient) and (not Finished) then
    FClient.StopListening;
end;

procedure TvmRedisPubSubListenerThread.Execute;
begin
  if Assigned(FHost) then
    FHost.Listen(FToken)
  else if Assigned(FClient) then
    FClient.StartListening;
end;

end.
