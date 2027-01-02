{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.PubSub.Tests
 Copyright (C) 2025-2030 Muzio Valerio
 Author: Muzio Valerio
 Date: 14-gen-2025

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
  - Test DUnitX per Redis Pub/Sub
       I publisher vengono ora creati tramite IvmRedisClient.CreatePublisher
       e i subscriber tramite IvmRedisClient.CreateSubscriber, oltre alla
       costruzione diretta precedente.

 Purpose:
 History:
  - Update: 2026 - Allineamento alle interfacce aggiornate

 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
 - Updated:   13/11/2026 - Test_Client_CreatePubSub_UsesClientProvider (punto 8),
   Test_Publisher_PubSubNumSub_DuplicateChannels (punto 10)
 - Updated:   29/12/2026 - transport e server da vmRedis.Tests.Config (punti 24, 27);
   test di ascolto oltre ReadTimeout (punto 5) e di Disconnect durante l'ascolto
 - Updated:   29/12/2026 - la suite compila anche in Win64; un'asserzione fallita con il
   listener attivo non blocca più la suite
 - Updated:   29/12/2026 - callback per canale, riconnessione, comandi durante l'ascolto,
   arresto del listener (#19)
-----------------------------------------------------------------------------}

unit vmRedis.PubSub.Tests;

interface

uses
  DUnitX.TestFramework,
  System.SysUtils,
  System.Classes,
  System.SyncObjs,
  System.Threading,
  System.Generics.Collections,
  vmRedis.Client,
  vmRedis.Client.Intf,
  vmRedis.PubSub,
  vmRedis.Connection.Config,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Registry,
  vmRedis.Types;

type
  [TestFixture]
  TvmRedisPubSubTests = class
  private
    FConfig: TvmRedisConnectionConfig;
    FPublisher: IvmRedisPubSubPublisher;
    FSubscriber: IvmRedisPubSubClient;
    FReceivedMessages: TList<TvmRedisPubSubMessage>;
    FSystemMessages: TList<TvmRedisPubSubMessage>;
    FMessageLock: TCriticalSection;

    procedure OnMessageReceived(const aMessage: TvmRedisPubSubMessage);

    // Subscriber con un nome client riconoscibile, per poterlo disconnettere dal server
    function  NewNamedSubscriber(out aName: string): IvmRedisPubSubClient;
    procedure KillClient(const aName: string);
    // Callback che aggiunge "etichetta=payload" a aList per ogni messaggio
    function  Recorder(aList: TStrings; const aTag: string): TvmRedisMessageCallback;
    procedure CheckEventually(const aCondition: TFunc<Boolean>; const aMessage: string);
  public
    [Setup]
    procedure Setup;
    [TearDown]
    procedure TearDown;

    // -------------------------------------------------------------------------
    // Test Publisher
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Publisher_Connect;
    [Test]
    procedure Test_Publisher_Publish_NoSubscribers;
    [Test]
    procedure Test_Publisher_Publish_WithSubscribers;
    [Test]
    procedure Test_Publisher_PubSubChannels;
    [Test]
    procedure Test_Publisher_PubSubNumSub;
    [Test]
    procedure Test_Publisher_PubSubNumSub_DuplicateChannels;
    [Test]
    procedure Test_Publisher_PubSubNumPat;

    // -------------------------------------------------------------------------
    // Test Subscriber
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Subscriber_Connect;
    [Test]
    procedure Test_Subscriber_Subscribe_SingleChannel;
    [Test]
    procedure Test_Subscriber_Subscribe_MultipleChannels;
    [Test]
    procedure Test_Subscriber_Unsubscribe;
    [Test]
    procedure Test_Subscriber_PSubscribe_Pattern;
    [Test]
    procedure Test_Subscriber_PUnsubscribe;

    // -------------------------------------------------------------------------
    // Test Messaging
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Messaging_PublishReceive;
    [Test]
    procedure Test_Messaging_MultipleMessages;
    [Test]
    procedure Test_Messaging_PatternMatching;
    [Test]
    procedure Test_Messaging_MultipleSubscribers;

    // -------------------------------------------------------------------------
    // Test Thread Listener
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Listener_StartStop;
    [Test]
    procedure Test_Listener_ReceiveInBackground;

    // -------------------------------------------------------------------------
    // Test Factory Methods su IvmRedisClient
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Client_CreatePublisher;
    [Test]
    procedure Test_Client_CreateSubscriber;
    [Test]
    procedure Test_Client_Publish_DirectMethod;
    [Test]
    procedure Test_Client_CreatePubSub_UsesClientProvider;

    // -------------------------------------------------------------------------
    // Test Validazioni
    // -------------------------------------------------------------------------
    [Test]
    procedure Test_Validation_EmptyChannel;
    [Test]
    procedure Test_Validation_EmptyPattern;

    // Ascolto oltre ReadTimeout e chiusura (punti 5, 19)
    [Test]
    procedure Test_Listener_SurvivesReadTimeout;
    [Test]
    procedure Test_Listener_DisconnectWhileListening;

    // Punto 19
    [Test]
    procedure Test_PerSubscription_EachCallbackGetsItsMessages;
    [Test]
    procedure Test_PerSubscription_ResubscribeReplacesOnlyThatCallback;
    [Test]
    procedure Test_Unsubscribe_ConfirmationReachesCallback;
    [Test]
    procedure Test_WhileListening_SubscribeAndUnsubscribe;
    [Test]
    procedure Test_WhileListening_ConcurrentCommands;
    [Test]
    procedure Test_Lost_ConnectRestoresSubscriptions;
    [Test]
    procedure Test_Disconnect_ForgetsSubscriptions;
    [Test]
    procedure Test_AutoReconnect_RestoresSubscriptions;
    [Test]
    procedure Test_AutoReconnect_SubscribeWhileOffline;
    [Test]
    procedure Test_AutoReconnect_StopWhileOffline;
    [Test]
    procedure Test_Thread_FreeStopsListener;
    [Test]
    procedure Test_Thread_StopBeforeListeningStarts;
  end;

implementation

uses
  System.Diagnostics,
  vmRedis.Transport.Base,
  vmRedis.Tests.Config;

const
  OFFLINE = 'offline';

var
  gOffline: Boolean;
  gSentCommands: TStringList;   // comandi ricevuti dal transport finto
  gSentLock: TCriticalSection;

type
  // Transport senza server: gOffline = True simula la rete assente
  TOfflineTransport = class(TvmRedisBufferedTransport)
  protected
    function  TransportName: string; override;
    procedure DoConnect; override;
    procedure DoDisconnect; override;
    procedure DoSend(const aData: TBytes); override;
    function  DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer; override;
  end;

function TOfflineTransport.TransportName: string;
begin
  Result := OFFLINE;
end;

procedure TOfflineTransport.DoConnect;
begin
  if gOffline then
    raise Exception.Create('rete assente');
end;

procedure TOfflineTransport.DoDisconnect;
begin
  // Niente da chiudere
end;

procedure TOfflineTransport.DoSend(const aData: TBytes);
begin
  if gOffline then
    raise Exception.Create('rete assente');

  gSentLock.Enter;
  try
    gSentCommands.Add(TEncoding.UTF8.GetString(aData).Replace(#13#10, ' '));
  finally
    gSentLock.Leave;
  end;
end;

function TOfflineTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
begin
  if gOffline then
    raise Exception.Create('rete assente');

  Sleep(10);
  Result := 0;
end;

// Quante volte il transport finto ha ricevuto un comando che contiene aText
function SentCount(const aText: string): Integer;
begin
  Result := 0;

  gSentLock.Enter;
  try
    for var lCommand in gSentCommands do
      if lCommand.Contains(aText) then
        Inc(Result);
  finally
    gSentLock.Leave;
  end;
end;

function UniqueName(const aPrefix: string): string;
begin
  Result := aPrefix + ':' + TGUID.NewGuid.ToString.Trim(['{', '}']);
end;

{ TvmRedisPubSubTests }

procedure TvmRedisPubSubTests.Setup;
begin
  FConfig := TestConfig;
  FConfig.ConnectionTimeout := 5000;
  FConfig.ReadTimeout := 5000;

  FPublisher := TvmRedisPubSubPublisher.Create(FConfig, nil, TestTransport);
  FSubscriber := TvmRedisPubSubClient.Create(FConfig, nil, TestTransport);

  FReceivedMessages := TList<TvmRedisPubSubMessage>.Create;
  FSystemMessages := TList<TvmRedisPubSubMessage>.Create;
  FMessageLock := TCriticalSection.Create;
end;

procedure TvmRedisPubSubTests.TearDown;
begin
  // Prima unsubscribe (listener ancora attivo può leggere le conferme)
  if Assigned(FSubscriber) and FSubscriber.IsConnected then
  begin
    FSubscriber.Unsubscribe([]);
    FSubscriber.PUnsubscribe([]);
  end;

  // Poi ferma il listener
  if Assigned(FSubscriber) and FSubscriber.IsListening then
    FSubscriber.StopListening;

  // Infine disconnette
  if Assigned(FSubscriber) and FSubscriber.IsConnected then
    FSubscriber.Disconnect;

  if Assigned(FPublisher) and FPublisher.IsConnected then
    FPublisher.Disconnect;

  FSubscriber := nil;
  FPublisher := nil;

  FMessageLock.Free;
  FReceivedMessages.Free;
  FSystemMessages.Free;
end;

procedure TvmRedisPubSubTests.OnMessageReceived(const aMessage: TvmRedisPubSubMessage);
begin
  FMessageLock.Enter;
  try
    // Separa messaggi effettivi da messaggi di sistema
    if aMessage.MessageType in [rmtMessage, rmtPMessage] then
      FReceivedMessages.Add(aMessage)
    else if aMessage.MessageType in [rmtSubscribe, rmtUnsubscribe, rmtPSubscribe, rmtPUnsubscribe] then
      FSystemMessages.Add(aMessage);
  finally
    FMessageLock.Leave;
  end;
end;

{$REGION 'Test Publisher'}

procedure TvmRedisPubSubTests.Test_Publisher_Connect;
begin
  FPublisher.Connect;
  Assert.IsTrue(FPublisher.IsConnected, 'Publisher dovrebbe essere connesso');
  FPublisher.Disconnect;
  Assert.IsFalse(FPublisher.IsConnected, 'Publisher dovrebbe essere disconnesso');
end;

procedure TvmRedisPubSubTests.Test_Publisher_Publish_NoSubscribers;
var
  lCount: Integer;
begin
  FPublisher.Connect;
  
  lCount := FPublisher.Publish('test:channel', 'test message');
  Assert.AreEqual(0, lCount, 'Nessun subscriber dovrebbe ricevere il messaggio');

  FPublisher.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Publisher_Publish_WithSubscribers;
var
  lCount: Integer;
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;
  
  // Subscribe in un task separato
  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:pubsub'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  // Aspetta che il subscriber sia pronto
  Sleep(500);
  
  // Pubblica messaggio
  lCount := FPublisher.Publish('test:pubsub', 'Hello Subscriber!');
  Assert.AreEqual(1, lCount, 'Un subscriber dovrebbe ricevere il messaggio');

  // Aspetta ricezione
  Sleep(200);
  
  // Verifica messaggio ricevuto
  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(1, FReceivedMessages.Count, 'Dovrebbe aver ricevuto 1 messaggio');
    Assert.AreEqual('test:pubsub', FReceivedMessages[0].Channel);
    Assert.AreEqual('Hello Subscriber!', FReceivedMessages[0].Payload);
  finally
    FMessageLock.Leave;
  end;
  
  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Publisher_PubSubChannels;
var
  lChannels: TArray<string>;
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  // Subscribe a un canale
  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:active:channel'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  // Ottieni lista canali attivi
  lChannels := FPublisher.PubSubChannels('test:active:*');
  Assert.IsTrue(Length(lChannels) >= 1, 'Dovrebbe trovare almeno 1 canale attivo');

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Publisher_PubSubNumSub;
var
  lNumSub: TDictionary<string, Integer>;
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:numsub:channel'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  lNumSub := FPublisher.PubSubNumSub(['test:numsub:channel']);
  try
    Assert.IsTrue(lNumSub.ContainsKey('test:numsub:channel'),
      'Dovrebbe contenere il canale');
    Assert.AreEqual(1, lNumSub['test:numsub:channel'],
      'Dovrebbe esserci 1 subscriber');
  finally
    lNumSub.Free;
  end;

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Publisher_PubSubNumSub_DuplicateChannels;
var
  lNumSub: TDictionary<string, Integer>;
begin
  // Redis ripete la coppia canale/numero per ogni canale duplicato:
  // PubSubNumSub non deve sollevare eccezioni e deve restituire una sola voce
  FPublisher.Connect;
  try
    lNumSub := FPublisher.PubSubNumSub(['test:numsub:dup', 'test:numsub:dup']);
    try
      Assert.AreEqual<Integer>(1, lNumSub.Count, 'Un canale duplicato dovrebbe produrre una sola voce');
      Assert.IsTrue(lNumSub.ContainsKey('test:numsub:dup'), 'Dovrebbe contenere il canale');
      Assert.AreEqual(0, lNumSub['test:numsub:dup'], 'Nessun subscriber sul canale');
    finally
      lNumSub.Free;
    end;
  finally
    FPublisher.Disconnect;
  end;
end;

procedure TvmRedisPubSubTests.Test_Publisher_PubSubNumPat;
var
  lNumPat: Integer;
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.PSubscribe(['test:pattern:*'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  lNumPat := FPublisher.PubSubNumPat;
  Assert.IsTrue(lNumPat >= 1, 'Dovrebbe esserci almeno 1 pattern subscription');

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

{$ENDREGION}

{$REGION 'Test Subscriber'}

procedure TvmRedisPubSubTests.Test_Subscriber_Connect;
begin
  FSubscriber.Connect;
  Assert.IsTrue(FSubscriber.IsConnected, 'Subscriber dovrebbe essere connesso');
  FSubscriber.Disconnect;
  Assert.IsFalse(FSubscriber.IsConnected, 'Subscriber dovrebbe essere disconnesso');
end;

procedure TvmRedisPubSubTests.Test_Subscriber_Subscribe_SingleChannel;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:single:channel'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  // Pubblica e verifica ricezione
  FPublisher.Publish('test:single:channel', 'test');
  Sleep(200);

  FMessageLock.Enter;
  try
    Assert.IsTrue(FSystemMessages.Count >= 1, 'Dovrebbe esserci almeno 1 messaggio di sistema SUBSCRIBE');
    Assert.AreEqual(rmtSubscribe, FSystemMessages[0].MessageType);
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Subscriber_Subscribe_MultipleChannels;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:ch1', 'test:ch2', 'test:ch3'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  FMessageLock.Enter;
  try
    Assert.IsTrue(FSystemMessages.Count >= 3,
      'Dovrebbero esserci almeno 3 messaggi di sistema SUBSCRIBE');
  finally
    FMessageLock.Leave;
  end;

  // Verifica che i messaggi su tutti e tre i canali vengano ricevuti
  FPublisher.Publish('test:ch1', 'msg1');
  FPublisher.Publish('test:ch2', 'msg2');
  FPublisher.Publish('test:ch3', 'msg3');
  Sleep(300);

  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(3, FReceivedMessages.Count,
      'Tutti e 3 i messaggi dovrebbero essere ricevuti');
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Subscriber_Unsubscribe;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:unsub:channel'], OnMessageReceived);

      // Unsubscribe dopo un po'
      Sleep(300);
      FSubscriber.Unsubscribe(['test:unsub:channel']);

      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  // Dopo unsubscribe, nessun messaggio dovrebbe essere ricevuto
  var lCount := FPublisher.Publish('test:unsub:channel', 'test');
  Assert.AreEqual(0, lCount, 'Nessun subscriber dovrebbe essere attivo dopo unsubscribe');

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Subscriber_PSubscribe_Pattern;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.PSubscribe(['test:psub:*'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  FPublisher.Publish('test:psub:channel1', 'msg1');
  FPublisher.Publish('test:psub:channel2', 'msg2');
  Sleep(300);

  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(2, FReceivedMessages.Count,
      'PSUBSCRIBE dovrebbe ricevere messaggi da tutti i canali che matchano il pattern');
    Assert.AreEqual(rmtPMessage, FReceivedMessages[0].MessageType,
      'Tipo di messaggio dovrebbe essere rmtPMessage');
    Assert.AreEqual('test:psub:*', FReceivedMessages[0].Pattern,
      'Pattern dovrebbe corrispondere');
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Subscriber_PUnsubscribe;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.PSubscribe(['test:punsubscribe:*'], OnMessageReceived);
      Sleep(300);
      FSubscriber.PUnsubscribe(['test:punsubscribe:*']);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  var lCount := FPublisher.Publish('test:punsubscribe:channel', 'test');
  Assert.AreEqual(0, lCount,
    'Nessun subscriber dovrebbe essere attivo dopo punsubscribe');

  FSubscriber.StopListening;
  lTask.Wait;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

{$ENDREGION}

{$REGION 'Test Messaging'}

procedure TvmRedisPubSubTests.Test_Messaging_PublishReceive;
var
  lTask: ITask;
  lMessagePayload: string;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lMessagePayload := 'Test message payload';

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:messaging'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  FPublisher.Publish('test:messaging', lMessagePayload);
  Sleep(200);

  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(1, FReceivedMessages.Count);
    Assert.AreEqual(lMessagePayload, FReceivedMessages[0].Payload);
    Assert.AreEqual(rmtMessage, FReceivedMessages[0].MessageType);
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;
end;

procedure TvmRedisPubSubTests.Test_Messaging_MultipleMessages;
var
  lTask: ITask;
  I: Integer;
const
  MESSAGE_COUNT = 10;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.Subscribe(['test:multiple'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  for I := 1 to MESSAGE_COUNT do
  begin
    FPublisher.Publish('test:multiple', Format('Message %d', [I]));
    Sleep(10);
  end;

  Sleep(500);

  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(MESSAGE_COUNT, FReceivedMessages.Count,
      Format('Dovrebbe ricevere %d messaggi', [MESSAGE_COUNT]));
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;
end;

procedure TvmRedisPubSubTests.Test_Messaging_PatternMatching;
var
  lTask: ITask;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  lTask := TTask.Create(
    procedure
    begin
      FSubscriber.PSubscribe(['events:*'], OnMessageReceived);
      FSubscriber.StartListening;
    end
  );
  lTask.Start;

  Sleep(500);

  FPublisher.Publish('events:user:login',   'user1 logged in');
  FPublisher.Publish('events:user:logout',  'user1 logged out');
  FPublisher.Publish('events:system:start', 'system started');
  Sleep(300);

  FMessageLock.Enter;
  try
    Assert.AreEqual<Integer>(3, FReceivedMessages.Count);

    for var lMsg in FReceivedMessages do
    begin
      Assert.AreEqual(rmtPMessage, lMsg.MessageType);
      Assert.AreEqual('events:*', lMsg.Pattern);
      Assert.IsTrue(lMsg.Channel.StartsWith('events:'));
    end;
  finally
    FMessageLock.Leave;
  end;

  FSubscriber.StopListening;
  lTask.Wait;
end;

procedure TvmRedisPubSubTests.Test_Messaging_MultipleSubscribers;
var
  lSubscriber2: IvmRedisPubSubClient;
  lMessages2: TList<TvmRedisPubSubMessage>;
  lLock2: TCriticalSection;
  lTask1, lTask2: ITask;
  lChannel: string;
begin
  lChannel := 'test:multi:subs:' + IntToStr(TThread.GetTickCount);
  FPublisher.Connect;
  FSubscriber.Connect;

  lSubscriber2 := TvmRedisPubSubClient.Create(FConfig);
  lSubscriber2.Connect;

  lMessages2 := TList<TvmRedisPubSubMessage>.Create;
  lLock2 := TCriticalSection.Create;
  try
    lTask1 := TTask.Create(
      procedure
      begin
        FSubscriber.Subscribe([lChannel], OnMessageReceived);
        FSubscriber.StartListening;
      end
    );
    lTask1.Start;

    lTask2 := TTask.Create(
      procedure
      begin
        lSubscriber2.Subscribe([lChannel],
          procedure(const AMsg: TvmRedisPubSubMessage)
          begin
            if AMsg.MessageType = rmtMessage then
            begin
              lLock2.Enter;
              try
                lMessages2.Add(AMsg);
              finally
                lLock2.Leave;
              end;
            end;
          end
        );
        lSubscriber2.StartListening;
      end
    );
    lTask2.Start;

    Sleep(500);

    var lCount := FPublisher.Publish(lChannel, 'Message for all');
    Assert.AreEqual(2, lCount, 'Due subscriber dovrebbero ricevere');

    Sleep(300);

    FMessageLock.Enter;
    try
      Assert.AreEqual<Integer>(1, FReceivedMessages.Count);
    finally
      FMessageLock.Leave;
    end;

    lLock2.Enter;
    try
      Assert.AreEqual<Integer>(1, lMessages2.Count);
    finally
      lLock2.Leave;
    end;

    FSubscriber.StopListening;
    lSubscriber2.StopListening;
    lTask1.Wait;
    lTask2.Wait;

    lSubscriber2.Disconnect;
  finally
    lLock2.Free;
    lMessages2.Free;
  end;
end;

{$ENDREGION}

{$REGION 'Test Thread Listener'}

procedure TvmRedisPubSubTests.Test_Listener_StartStop;
var
  lListenerThread: TvmRedisPubSubListenerThread;
begin
  FSubscriber.Connect;
  FSubscriber.Subscribe(['test:listener'], OnMessageReceived);

  lListenerThread := TvmRedisPubSubListenerThread.Create(FSubscriber);
  try
    lListenerThread.Start;
    Sleep(500);

    Assert.IsTrue(FSubscriber.IsListening, 'Listener dovrebbe essere in ascolto');

    FSubscriber.StopListening;
    lListenerThread.WaitFor;

    Assert.IsFalse(FSubscriber.IsListening, 'Listener dovrebbe essere fermato');
  finally
    // Se un'asserzione fallisce il listener è ancora attivo, e Free lo
    // aspetterebbe per sempre
    FSubscriber.StopListening;
    lListenerThread.Free;
  end;

  FSubscriber.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Listener_ReceiveInBackground;
var
  lListenerThread: TvmRedisPubSubListenerThread;
begin
  FPublisher.Connect;
  FSubscriber.Connect;

  FSubscriber.Subscribe(['test:background'], OnMessageReceived);

  lListenerThread := TvmRedisPubSubListenerThread.Create(FSubscriber);
  try
    lListenerThread.Start;
    Sleep(500);

    FPublisher.Publish('test:background', 'Background message');
    Sleep(200);

    FMessageLock.Enter;
    try
      Assert.AreEqual<Integer>(1, FReceivedMessages.Count,                        'Dovrebbe ricevere messaggio in background');
      Assert.AreEqual('Background message', FReceivedMessages[0].Payload);
    finally
      FMessageLock.Leave;
    end;

    FSubscriber.StopListening;
    lListenerThread.WaitFor;
  finally
    // Se un'asserzione fallisce il listener è ancora attivo, e Free lo
    // aspetterebbe per sempre
    FSubscriber.StopListening;
    lListenerThread.Free;
  end;

  FPublisher.Disconnect;
  FSubscriber.Disconnect;
end;

{$ENDREGION}

{$REGION 'Test Factory Methods su IvmRedisClient'}

procedure TvmRedisPubSubTests.Test_Client_CreatePublisher;
var
  lClient: IvmRedisClient;
  lPub: IvmRedisPubSubPublisher;
begin
  lClient := TvmRedisClient.New(FConfig);
  lClient.Connect;
  try
    lPub := lClient.CreatePublisher;
    Assert.IsNotNull(lPub, 'CreatePublisher dovrebbe restituire un publisher non nullo');

    lPub.Connect;
    Assert.IsTrue(lPub.IsConnected, 'Publisher creato da client dovrebbe connettersi');
    lPub.Disconnect;
  finally
    lClient.Disconnect;
  end;
end;

procedure TvmRedisPubSubTests.Test_Client_CreateSubscriber;
var
  lClient: IvmRedisClient;
  lSub: IvmRedisPubSubClient;
begin
  lClient := TvmRedisClient.New(FConfig);
  lClient.Connect;
  try
    lSub := lClient.CreateSubscriber;
    Assert.IsNotNull(lSub, 'CreateSubscriber dovrebbe restituire un subscriber non nullo');

    lSub.Connect;
    Assert.IsTrue(lSub.IsConnected, 'Subscriber creato da client dovrebbe connettersi');
    lSub.Disconnect;
  finally
    lClient.Disconnect;
  end;
end;

procedure TvmRedisPubSubTests.Test_Client_Publish_DirectMethod;
var
  lClient: IvmRedisClient;
  lCount: Integer;
begin
  lClient := TvmRedisClient.New(FConfig);
  lClient.Connect;
  try
    // Publish senza subscriber -> 0 destinatari
    lCount := lClient.Publish('test:client:publish', 'direct publish message');
    Assert.AreEqual(0, lCount, 'Nessun subscriber dovrebbe ricevere il messaggio');
  finally
    lClient.Disconnect;
  end;
end;

procedure TvmRedisPubSubTests.Test_Client_CreatePubSub_UsesClientProvider;
const
  SPY_PROVIDER = 'spy-transport';
var
  lAcquireCount: Integer;
  lClient: IvmRedisClient;
  lPub: IvmRedisPubSubPublisher;
  lSub: IvmRedisPubSubClient;
begin
  // Provider "spia": conta le richieste e delega a quello dei test. Se publisher e
  // subscriber non usano il provider del client, il contatore resta a 1.
  lAcquireCount := 0;
  TvmRedisTransportRegistry.RegisterProvider(SPY_PROVIDER,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Inc(lAcquireCount);
      Result := TvmRedisTransportRegistry.Acquire(TestTransport, aConfig, aLogger);
    end);

  lClient := TvmRedisClient.New(FConfig, nil, SPY_PROVIDER);
  Assert.AreEqual(1, lAcquireCount, 'Il client dovrebbe richiedere un trasporto al provider spia');

  lPub := lClient.CreatePublisher;
  Assert.AreEqual(2, lAcquireCount, 'CreatePublisher dovrebbe usare il provider del client');

  lSub := lClient.CreateSubscriber;
  Assert.AreEqual(3, lAcquireCount, 'CreateSubscriber dovrebbe usare il provider del client');

  lPub.Connect;
  lSub.Connect;
  try
    Assert.IsTrue(lPub.IsConnected, 'Il publisher dovrebbe connettersi tramite il provider del client');
    Assert.IsTrue(lSub.IsConnected, 'Il subscriber dovrebbe connettersi tramite il provider del client');
  finally
    lSub.Disconnect;
    lPub.Disconnect;
  end;
end;

{$ENDREGION}

{$REGION 'Test Validazioni'}

procedure TvmRedisPubSubTests.Test_Validation_EmptyChannel;
begin
  FPublisher.Connect;

  Assert.WillRaise(
    procedure
    begin
      FPublisher.Publish('', 'message');
    end,
    EvmRedisValidationException,
    'Dovrebbe sollevare eccezione per canale vuoto'
  );
end;

procedure TvmRedisPubSubTests.Test_Validation_EmptyPattern;
begin
  FSubscriber.Connect;

  Assert.WillRaise(
    procedure
    begin
      var lEmpty: TArray<string>;
      SetLength(lEmpty, 0);
      FSubscriber.PSubscribe(lEmpty, OnMessageReceived);
    end,
    EvmRedisValidationException,
    'Dovrebbe sollevare eccezione per pattern vuoto'
  );
end;

{$ENDREGION}

{$REGION 'Test ascolto oltre ReadTimeout'}

procedure TvmRedisPubSubTests.Test_Listener_SurvivesReadTimeout;
var
  lReceived: TEvent;
begin
  var lConfig := FConfig;
  lConfig.ReadTimeout := 500;

  var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(lConfig, nil, TestTransport);
  FPublisher.Connect;
  lSub.Connect;

  lReceived := TEvent.Create(nil, True, False, '');
  try
    lSub.Subscribe(['test:silence'],
      procedure(const aMessage: TvmRedisPubSubMessage)
      begin
        if aMessage.MessageType = rmtMessage then
          lReceived.SetEvent;
      end);

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;

      // Silenzio per tre volte ReadTimeout
      Sleep(1500);
      Assert.IsTrue(lSub.IsListening, 'L''ascolto non dovrebbe terminare per il silenzio');

      FPublisher.Publish('test:silence', 'ancora qui');
      Assert.IsTrue(lReceived.WaitFor(3000) = wrSignaled, 'Il messaggio dopo il silenzio dovrebbe arrivare');
    finally
      lSub.StopListening;
      lThread.WaitFor;
      lThread.Free;
    end;
  finally
    lSub.Disconnect;
    lReceived.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_Listener_DisconnectWhileListening;
begin
  for var I := 1 to 5 do
  begin
    var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(FConfig, nil, TestTransport);
    lSub.Connect;
    lSub.Subscribe(['test:disconnect'],
      procedure(const aMessage: TvmRedisPubSubMessage)
      begin
      end);

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      Sleep(100);

      var lWatch := TStopwatch.StartNew;
      lSub.Disconnect;
      lThread.WaitFor;

      Assert.IsTrue(lThread.FatalException = nil, 'Il listener non dovrebbe terminare con un errore');
      Assert.IsFalse(lSub.IsListening);
      Assert.IsTrue(lWatch.ElapsedMilliseconds < 2000, 'La chiusura dovrebbe essere rapida');
    finally
      lThread.Free;
    end;
  end;
end;

{$ENDREGION}

{$REGION 'Test Sottoscrizioni e Riconnessione (punto 19)'}

function TvmRedisPubSubTests.NewNamedSubscriber(out aName: string): IvmRedisPubSubClient;
begin
  aName := UniqueName('test-pubsub');

  var lConfig := FConfig;
  lConfig.ClientName := aName;

  Result := TvmRedisPubSubClient.Create(lConfig, nil, TestTransport);
  Result.Connect;
end;

procedure TvmRedisPubSubTests.KillClient(const aName: string);
begin
  var lAdmin := TvmRedisClient.New(FConfig, nil, TestTransport);
  lAdmin.Connect;

  for var lLine in lAdmin.ExecuteCommand(['CLIENT', 'LIST']).AsString.Split([#10]) do
    if lLine.Contains('name=' + aName + ' ') then
    begin
      // La riga comincia con "id=<numero> "
      lAdmin.ExecuteCommand(['CLIENT', 'KILL', 'ID', lLine.Substring(3, lLine.IndexOf(' ') - 3)]);
      Exit;
    end;

  Assert.Fail('Client non trovato: ' + aName);
end;

function TvmRedisPubSubTests.Recorder(aList: TStrings; const aTag: string): TvmRedisMessageCallback;
begin
  Result :=
    procedure(const aMessage: TvmRedisPubSubMessage)
    begin
      FMessageLock.Enter;
      try
        case aMessage.MessageType of
          rmtMessage, rmtPMessage:         aList.Add(aTag + '=' + aMessage.Payload);
          rmtUnsubscribe, rmtPUnsubscribe: aList.Add(aTag + ' annullato');
        end;
      finally
        FMessageLock.Leave;
      end;
    end;
end;

procedure TvmRedisPubSubTests.CheckEventually(const aCondition: TFunc<Boolean>; const aMessage: string);
begin
  var lWatch := TStopwatch.StartNew;

  while lWatch.ElapsedMilliseconds < 5000 do
  begin
    FMessageLock.Enter;
    try
      if aCondition() then
        Exit;
    finally
      FMessageLock.Leave;
    end;

    Sleep(20);
  end;

  Assert.Fail(aMessage);
end;

procedure TvmRedisPubSubTests.Test_PerSubscription_EachCallbackGetsItsMessages;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  try
    FPublisher.Connect;
    var lSub := NewNamedSubscriber(lName);
    lSub.Subscribe([lBase + ':a'], Recorder(lList, 'A'));
    lSub.Subscribe([lBase + ':b'], Recorder(lList, 'B'));
    lSub.PSubscribe([lBase + ':*'], Recorder(lList, 'P'));

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase + ':pronto', 'x') = 1 end, 'Pattern non attivo');

      FPublisher.Publish(lBase + ':a', '1');
      FPublisher.Publish(lBase + ':b', '2');

      CheckEventually(
        function: Boolean
        begin
          Result := (lList.IndexOf('A=1') >= 0) and (lList.IndexOf('B=2') >= 0) and
                    (lList.IndexOf('P=1') >= 0) and (lList.IndexOf('P=2') >= 0);
        end, 'Ogni callback dovrebbe ricevere i propri messaggi');

      Assert.AreEqual(-1, lList.IndexOf('A=2'), 'Il callback di a non deve ricevere i messaggi di b');
      Assert.AreEqual(-1, lList.IndexOf('B=1'), 'Il callback di b non deve ricevere i messaggi di a');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_PerSubscription_ResubscribeReplacesOnlyThatCallback;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  try
    FPublisher.Connect;
    var lSub := NewNamedSubscriber(lName);
    lSub.Subscribe([lBase + ':a', lBase + ':b'], Recorder(lList, 'VECCHIO'));
    lSub.Subscribe([lBase + ':a'], Recorder(lList, 'NUOVO'));

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase + ':a', '1') = 1 end, 'Canale non attivo');
      FPublisher.Publish(lBase + ':b', '2');

      CheckEventually(
        function: Boolean
        begin
          Result := (lList.IndexOf('NUOVO=1') >= 0) and (lList.IndexOf('VECCHIO=2') >= 0);
        end, 'Messaggi non ricevuti');
      Assert.AreEqual(-1, lList.IndexOf('VECCHIO=1'), 'Il callback di a dovrebbe essere stato sostituito');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_Unsubscribe_ConfirmationReachesCallback;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  try
    var lSub := NewNamedSubscriber(lName);
    lSub.Subscribe([lBase + ':a'], Recorder(lList, 'A'));
    lSub.PSubscribe([lBase + ':*'], Recorder(lList, 'P'));

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      lSub.Unsubscribe([]);
      lSub.PUnsubscribe([lBase + ':*']);

      CheckEventually(
        function: Boolean
        begin
          Result := (lList.IndexOf('A annullato') >= 0) and (lList.IndexOf('P annullato') >= 0);
        end, 'La conferma dovrebbe arrivare al callback del canale');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_WhileListening_SubscribeAndUnsubscribe;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  try
    FPublisher.Connect;
    var lSub := NewNamedSubscriber(lName);

    // Ascolto avviato senza sottoscrizioni: arrivano dopo, da un altro thread
    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := lSub.IsListening end, 'Listener non partito');

      lSub.Subscribe([lBase], Recorder(lList, 'A'));
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase, '1') = 1 end, 'Subscribe non inviato');

      lSub.Unsubscribe([lBase]);
      lSub.Subscribe([lBase], Recorder(lList, 'B'));
      CheckEventually(
        function: Boolean
        begin
          FPublisher.Publish(lBase, '2');
          Result := lList.IndexOf('B=2') >= 0;
        end, 'La nuova sottoscrizione dovrebbe restare attiva dopo la conferma della vecchia');

      lSub.Unsubscribe([lBase]);
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase, '3') = 0 end, 'Unsubscribe non inviato');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_WhileListening_ConcurrentCommands;
const
  THREADS = 4;
  CHANNELS = 25;
var
  lName: string;
  lSub: IvmRedisPubSubClient;
  lReceived: Integer;

  function CreateWorker(const aBase: string): ITask;
  begin
    Result := TTask.Create(
      procedure
      begin
        for var I := 1 to CHANNELS do
          lSub.Subscribe([aBase + ':' + IntToStr(I)],
            procedure(const aMessage: TvmRedisPubSubMessage)
            begin
              if aMessage.MessageType = rmtMessage then
                TInterlocked.Increment(lReceived);
            end);
      end);
  end;

var
  lTasks: TArray<ITask>;
begin
  // Quattro thread si sottoscrivono mentre il listener riceve un flusso di messaggi
  var lBase := UniqueName('test:19');
  FPublisher.Connect;
  lReceived := 0;
  lSub := NewNamedSubscriber(lName);
  lSub.Subscribe([lBase + ':flusso'], nil);

  var lThread := TvmRedisPubSubListenerThread.Create(lSub);
  try
    lThread.Start;

    for var I := 1 to THREADS do
      lTasks := lTasks + [CreateWorker(lBase + ':' + IntToStr(I)).Start];
    for var I := 1 to 100 do
      FPublisher.Publish(lBase + ':flusso', 'x');
    TTask.WaitForAll(lTasks);

    CheckEventually(
      function: Boolean
      begin
        Result := Length(FPublisher.PubSubChannels(lBase + ':*')) = THREADS * CHANNELS + 1;
      end, 'Tutte le sottoscrizioni dovrebbero essere arrivate al server');

    for var I := 1 to THREADS do
      for var J := 1 to CHANNELS do
        FPublisher.Publish(Format('%s:%d:%d', [lBase, I, J]), 'x');

    CheckEventually(function: Boolean begin Result := lReceived = THREADS * CHANNELS end, 'Messaggi mancanti');
    Assert.IsTrue(lSub.IsConnected, 'La connessione dovrebbe essere intatta');
  finally
    lThread.Free;
  end;
  lSub.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_Lost_ConnectRestoresSubscriptions;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  var lLost := 0;
  try
    FPublisher.Connect;
    var lSub := NewNamedSubscriber(lName);
    lSub.OnConnectionState :=
      procedure(aState: TvmRedisPubSubConnectionState; const aError: string)
      begin
        if (aState = rcsLost) and (aError <> '') then
          TInterlocked.Increment(lLost);
      end;
    lSub.Subscribe([lBase + ':a'], Recorder(lList, 'A'));
    lSub.PSubscribe([lBase + ':p*'], Recorder(lList, 'P'));

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase + ':a', '0') = 1 end, 'Canale non attivo');

      KillClient(lName);
      CheckEventually(function: Boolean begin Result := not lSub.IsListening end, 'Senza AutoReconnect l''ascolto dovrebbe terminare');
      Assert.AreEqual(1, lLost, 'La caduta dovrebbe essere segnalata una volta');
    finally
      lThread.Free;
    end;

    lSub.Connect;
    lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase + ':a', '1') = 1 end, 'Canale non ripristinato');
      FPublisher.Publish(lBase + ':p1', '2');

      CheckEventually(
        function: Boolean
        begin
          Result := (lList.IndexOf('A=1') >= 0) and (lList.IndexOf('P=2') >= 0);
        end, 'Le sottoscrizioni dovrebbero essere ripristinate con i loro callback');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_Disconnect_ForgetsSubscriptions;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  FPublisher.Connect;

  var lSub := NewNamedSubscriber(lName);
  lSub.Subscribe([lBase], OnMessageReceived);
  CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase, 'x') = 1 end, 'Canale non attivo');

  lSub.Disconnect;
  lSub.Connect;
  Sleep(200);
  Assert.AreEqual(0, FPublisher.Publish(lBase, 'x'), 'Un Disconnect voluto dimentica le sottoscrizioni');
  lSub.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_AutoReconnect_RestoresSubscriptions;
var
  lName: string;
begin
  var lBase := UniqueName('test:19');
  var lList := TStringList.Create;
  var lStates := '';
  try
    FPublisher.Connect;
    var lSub := NewNamedSubscriber(lName);
    lSub.AutoReconnect := True;
    lSub.OnConnectionState :=
      procedure(aState: TvmRedisPubSubConnectionState; const aError: string)
      begin
        FMessageLock.Enter;
        try
          if aState = rcsLost then
            lStates := lStates + 'L'
          else
            lStates := lStates + 'R';
        finally
          FMessageLock.Leave;
        end;
      end;
    lSub.Subscribe([lBase], Recorder(lList, 'A'));

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    try
      lThread.Start;
      CheckEventually(function: Boolean begin Result := FPublisher.Publish(lBase, '0') = 1 end, 'Canale non attivo');

      // Due cadute di seguito: la riconnessione deve funzionare ogni volta
      KillClient(lName);
      CheckEventually(function: Boolean begin Result := lStates = 'LR' end, 'Prima riconnessione');
      KillClient(lName);
      CheckEventually(function: Boolean begin Result := lStates = 'LRLR' end, 'Seconda riconnessione');

      CheckEventually(
        function: Boolean
        begin
          FPublisher.Publish(lBase, '1');
          Result := lList.IndexOf('A=1') >= 0;
        end, 'Il messaggio dopo la riconnessione dovrebbe arrivare');
      Assert.IsTrue(lSub.IsListening, 'L''ascolto dovrebbe continuare');
    finally
      lThread.Free;
    end;
    lSub.Disconnect;
  finally
    lList.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_AutoReconnect_SubscribeWhileOffline;
begin
  gOffline := False;
  var lBase := UniqueName('test:19');
  var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(FConfig, nil, OFFLINE);
  lSub.AutoReconnect := True;
  lSub.Connect;
  lSub.Subscribe([lBase + ':a', lBase + ':tolto'], nil);

  var lThread := TvmRedisPubSubListenerThread.Create(lSub);
  try
    lThread.Start;
    CheckEventually(function: Boolean begin Result := lSub.IsListening end, 'Listener non partito');

    gOffline := True;
    CheckEventually(function: Boolean begin Result := not lSub.IsConnected end, 'Caduta non rilevata');

    // Accettati anche senza connessione: contano alla riconnessione
    lSub.Subscribe([lBase + ':b'], nil);
    lSub.Unsubscribe([lBase + ':tolto']);

    gOffline := False;
    CheckEventually(function: Boolean begin Result := SentCount(lBase + ':b') = 1 end, 'Sottoscrizione non inviata alla riconnessione');

    Assert.AreEqual(2, SentCount(lBase + ':a'), 'Il canale a va inviato di nuovo una volta');
    Assert.AreEqual(1, SentCount(lBase + ':tolto'), 'Il canale annullato non va ripristinato');
  finally
    gOffline := False;
    lThread.Free;
  end;
  lSub.Disconnect;
end;

procedure TvmRedisPubSubTests.Test_AutoReconnect_StopWhileOffline;
begin
  gOffline := False;
  var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(FConfig, nil, OFFLINE);
  lSub.AutoReconnect := True;
  lSub.Connect;

  var lThread := TvmRedisPubSubListenerThread.Create(lSub);
  try
    lThread.Start;
    gOffline := True;
    CheckEventually(function: Boolean begin Result := not lSub.IsConnected end, 'Caduta non rilevata');

    // Abbastanza per arrivare a un'attesa di 1 secondo tra i tentativi
    Sleep(800);

    var lWatch := TStopwatch.StartNew;
    lSub.StopListening;
    lThread.WaitFor;
    Assert.IsTrue(lWatch.ElapsedMilliseconds < 400, 'Lo stop dovrebbe interrompere l''attesa tra i tentativi');
  finally
    gOffline := False;
    lThread.Free;
  end;
end;

procedure TvmRedisPubSubTests.Test_Thread_FreeStopsListener;
begin
  // Se Free non fermasse l'ascolto, questi cicli non finirebbero mai
  gOffline := False;

  for var I := 1 to 20 do
  begin
    var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(FConfig, nil, OFFLINE);
    lSub.Connect;

    var lThread := TvmRedisPubSubListenerThread.Create(lSub);
    lThread.Start;

    // Nei cicli pari Free arriva subito, in quelli dispari ad ascolto avviato
    if Odd(I) then
      CheckEventually(function: Boolean begin Result := lSub.IsListening end, 'Listener non partito');

    lThread.Free;
    Assert.IsFalse(lSub.IsListening, 'L''ascolto dovrebbe essere terminato');
  end;
end;

procedure TvmRedisPubSubTests.Test_Thread_StopBeforeListeningStarts;
begin
  gOffline := False;
  var lSub: IvmRedisPubSubClient := TvmRedisPubSubClient.Create(FConfig, nil, OFFLINE);
  lSub.Connect;

  // Lo stop arriva quando il thread esiste ma non sta ancora ascoltando
  var lThread := TvmRedisPubSubListenerThread.Create(lSub);
  try
    lSub.StopListening;
    lThread.Start;
    lThread.WaitFor;
  finally
    lThread.Free;
  end;

  // Un ascolto nuovo deve ripartire
  lThread := TvmRedisPubSubListenerThread.Create(lSub);
  try
    lThread.Start;
    CheckEventually(function: Boolean begin Result := lSub.IsListening end, 'Un nuovo ascolto dovrebbe partire');
  finally
    lThread.Free;
  end;
end;

{$ENDREGION}

initialization
  gSentLock := TCriticalSection.Create;
  gSentCommands := TStringList.Create;

  TvmRedisTransportRegistry.RegisterProvider(OFFLINE,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TOfflineTransport.Create(aConfig, aLogger);
    end);

finalization
  gSentCommands.Free;
  gSentLock.Free;

end.
