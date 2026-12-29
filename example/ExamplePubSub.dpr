{-----------------------------------------------------------------------------
 Project: ExamplePooling
 Unit Name: ExamplePubSub
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    muzio_dell
 Date:      06-apr-2026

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
-----------------------------------------------------------------------------}

program ExamplePubSub;


{$APPTYPE CONSOLE}

{$R *.res}


uses
  System.SysUtils,
  vmRedis.Client.Intf in '..\sources\vmRedis.Client.Intf.pas',
  vmRedis.Client in '..\sources\vmRedis.Client.pas',
  vmRedis.Connection.Config in '..\sources\vmRedis.Connection.Config.pas',
  vmRedis.HealthCheck in '..\sources\vmRedis.HealthCheck.pas',
  vmRedis.Logger.Empty in '..\sources\vmRedis.Logger.Empty.pas',
  vmRedis.Pool in '..\sources\vmRedis.Pool.pas',
  vmRedis.Protocol in '..\sources\vmRedis.Protocol.pas',
  vmRedis.PubSub in '..\sources\vmRedis.PubSub.pas',
  vmRedis.Response in '..\sources\vmRedis.Response.pas',
  vmRedis.Transport.Intf in '..\sources\vmRedis.Transport.Intf.pas',
  vmRedis.Transport.Registry in '..\sources\vmRedis.Transport.Registry.pas',
  vmRedis.Transport.Synapse in '..\sources\vmRedis.Transport.Synapse.pas',
  vmRedis.Types in '..\sources\vmRedis.Types.pas',
  vmRedis.Transport.Base in '..\sources\vmRedis.Transport.Base.pas',
  vmRedis.Transport.Rtl in '..\sources\vmRedis.Transport.Rtl.pas',
  vmRedis.Transport.Indy in '..\sources\vmRedis.Transport.Indy.pas',
  Example.Transport in 'Example.Transport.pas';

// ----------------------------------------------------------------------------
// Pattern 1: Uso diretto del lRedisClient principale per comandi normali + PUBLISH
// ----------------------------------------------------------------------------
procedure SimplePublishExample;
var
  lConfig: TvmRedisConnectionConfig;
  lRedisClient: IvmRedisClient;
begin
  // Host e porta scelti all'avvio (vedi Example.Transport)
  lConfig.Host := ExampleHost;
  lConfig.Port := ExamplePort;
  lConfig.ConnectionTimeout := 5000;
  lConfig.ReadTimeout := 30000;

  // Transport scelto all'avvio (vedi Example.Transport)
  lRedisClient := TvmRedisClient.New(lConfig, nil, ExampleTransport);

  lRedisClient.Connect;
  try
    // Operazioni normali
    lRedisClient.SetValue('user:1', 'John');
    Writeln(lRedisClient.Get('user:1').AsString);

    // Pubblica messaggi sulla stessa connessione
    lRedisClient.Publish('events', 'User logged in');
    lRedisClient.Publish('notifications', 'Welcome back!');
  finally
    lRedisClient.Disconnect;
  end;
end;

// ----------------------------------------------------------------------------
// Pattern 2: Client dedicati per Pub/Sub intensivo
// ----------------------------------------------------------------------------
procedure DedicatedClientsExample;
var
  lConfig: TvmRedisConnectionConfig;
begin
  // Host e porta scelti all'avvio (vedi Example.Transport)
  lConfig.Host := ExampleHost;
  lConfig.Port := ExamplePort;
  lConfig.ConnectionTimeout := 5000;
  lConfig.ReadTimeout := 30000;

  // Client principale per le operazioni normali
  var lMainClient := TvmRedisClient.New(lConfig, nil, ExampleTransport);
  lMainClient.Connect;

  // Publisher dedicato
  var lPublisher := lMainClient.CreatePublisher;
  lPublisher.Connect;

  // Subscriber dedicato
  var lSubscriber := lMainClient.CreateSubscriber;
  lSubscriber.Connect;

  try
    // Configura il Subscriber
    lSubscriber.Subscribe(['events', 'notifications'],
      procedure(const Msg: TvmRedisPubSubMessage)
      begin
        Writeln(Format('[%s] %s', [Msg.Channel, Msg.Payload]));
      end);

    // Avvia l'ascolto in un thread separato
    var lListenerThread := TvmRedisPubSubListenerThread.Create(lSubscriber);
    lListenerThread.Start;

    try
      // Opera con il client principale
      lMainClient.SetValue('status', 'active');

      // Pubblica messaggi
      lPublisher.Publish('events', 'System started');
      lPublisher.Publish('notifications', 'Ready to process');

      // Continua operazioni
      Sleep(5000);
    finally
      lSubscriber.StopListening;
      lListenerThread.WaitFor;
      lListenerThread.Free;
    end;
  finally
    lPublisher.Disconnect;
    lSubscriber.Disconnect;
    lMainClient.Disconnect;
  end;
end;

// ----------------------------------------------------------------------------
// Pattern 3: Applicazione completa con gestione eventi
// ----------------------------------------------------------------------------
type
  TvmRedisEventManager = class(TObject)
  private
    FConfig: TvmRedisConnectionConfig;
    FMainClient: IvmRedisClient;
    FPublisher: IvmRedisPubSubPublisher;
    FSubscriber: IvmRedisPubSubClient;
    FListenerThread: TvmRedisPubSubListenerThread;
    FLogger: IvmRedisLogger;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; aTransport: string = 'synapse'); reintroduce;
    destructor Destroy; override;

    // Operazioni normali
    procedure SaveData(const aKey, aValue: string);
    function LoadData(const aKey: string): string;

    // Eventi
    procedure PublishEvent(const aEventType, aData: string);
    procedure StartEventListening(aCallback: TvmRedisMessageCallback);
    procedure StopEventListening;
  end;

constructor TvmRedisEventManager.Create(const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; aTransport: string = 'synapse');
begin
  inherited Create;
  FConfig := aConfig;
  FLogger := aLogger;

  FMainClient := TvmRedisClient.New(FConfig, FLogger, aTransport);
  FMainClient.Connect;

  FPublisher := FMainClient.CreatePublisher;
  FPublisher.Connect;

  FSubscriber := FMainClient.CreateSubscriber;
  FSubscriber.Connect;
end;

destructor TvmRedisEventManager.Destroy;
begin
  StopEventListening;

  if Assigned(FPublisher) then
    FPublisher.Disconnect;

  if Assigned(FSubscriber) then
    FSubscriber.Disconnect;

  if Assigned(FMainClient) then
    FMainClient.Disconnect;

  inherited Destroy;
end;

procedure TvmRedisEventManager.SaveData(const aKey, aValue: string);
begin
  FMainClient.SetValue(aKey, aValue);
end;

function TvmRedisEventManager.LoadData(const aKey: string): string;
var
  lResponse: IvmRedisResponse;
begin
  lResponse := FMainClient.Get(aKey);
  if lResponse.IsNull then
    Result := ''
  else
    Result := lResponse.AsString;
end;

procedure TvmRedisEventManager.PublishEvent(const aEventType, aData: string);
begin
  FPublisher.Publish(aEventType, aData);
end;

procedure TvmRedisEventManager.StartEventListening(aCallback: TvmRedisMessageCallback);
begin
  FSubscriber.Subscribe(['user.login', 'user.logout', 'system.error'], aCallback);
  FListenerThread := TvmRedisPubSubListenerThread.Create(FSubscriber);
  FListenerThread.Start;
end;

procedure TvmRedisEventManager.StopEventListening;
begin
  if Assigned(FSubscriber) and FSubscriber.IsListening then
  begin
    FSubscriber.StopListening;

    if Assigned(FListenerThread) then
    begin
      FListenerThread.WaitFor;
      FListenerThread.Free;
      FListenerThread := nil;
    end;
  end;
end;

procedure UseEventManager;
var
  lConfig: TvmRedisConnectionConfig;
begin
  // Host e porta scelti all'avvio (vedi Example.Transport)
  lConfig.Host := ExampleHost;
  lConfig.Port := ExamplePort;
  lConfig.ConnectionTimeout := 5000;
  lConfig.ReadTimeout := 30000;

  var lManager := TvmRedisEventManager.Create(lConfig, nil, ExampleTransport);
  try
    lManager.StartEventListening(
      procedure(const Msg: TvmRedisPubSubMessage)
      begin
        Writeln(Format('Event: %s - %s', [Msg.Channel, Msg.Payload]));

        if Msg.Channel = 'user.login' then
          Writeln('User logged in!')
        else if Msg.Channel = 'system.error' then
          Writeln('ERROR: ' + Msg.Payload);
      end);

    lManager.SaveData('user:john', 'John Doe');
    Writeln('Loaded: ' + lManager.LoadData('user:john'));

    lManager.PublishEvent('user.login', 'john');
    lManager.PublishEvent('system.error', 'Connection timeout');

    Sleep(10000);
  finally
    lManager.Free;
  end;
end;

procedure MostraMenu;
begin
  Writeln;
  Writeln('=================================');
  Writeln('  Redis Client con Pub/Sub');
  Writeln('=================================');
  Writeln('1. Simple Publish Example');
  Writeln('2. Dedicated Clients Example');
  Writeln('3. Use Event Manager');
  Writeln('0. Esci');
  Writeln('=================================');
  Write('Scegli un''opzione (0-3): ');
end;

procedure EseguiScelta(scelta: Integer);
begin
  Writeln;
  case scelta of
    1:
    begin
      Writeln('Esecuzione SimplePublishExample...');
      SimplePublishExample;
      Writeln('SimplePublishExample completato.');
    end;
    2:
    begin
      Writeln('Esecuzione DedicatedClientsExample...');
      DedicatedClientsExample;
      Writeln('DedicatedClientsExample completato.');
    end;
    3:
    begin
      Writeln('Esecuzione UseEventManager...');
      UseEventManager;
      Writeln('UseEventManager completato.');
    end;
    0: Writeln('Uscita dal programma...');
  else
    Writeln('Opzione non valida!');
  end;
  Writeln;
end;

var
  scelta: Integer;
  input: string;
  continua: Boolean;

begin
  SelectExampleTransport;

  continua := True;

  try
    while continua do
    begin
      MostraMenu;

      try
        Readln(input);

        // Gestione input vuoto
        if input = '' then
        begin
          Writeln('Input non valido. Riprova.');
          Continue;
        end;

        scelta := StrToInt(input);

        if scelta = 0 then
          continua := False
        else
          EseguiScelta(scelta);

      except
        on E: EConvertError do
          Writeln('Errore: Inserisci un numero valido.');
        on E: Exception do
          Writeln('Errore: ' + E.Message);
      end;

      if continua then
      begin
        Writeln('Premi INVIO per continuare...');
        Readln;
      end;
    end;

    Writeln('Programma terminato.');

  except
    on E: Exception do
      Writeln('Errore critico: ' + E.Message);
  end;
end.


