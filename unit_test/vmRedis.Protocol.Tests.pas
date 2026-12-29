{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Protocol.Tests
 Copyright (C) 2026 Muzio Valerio
 Author:    Muzio Valerio
 Date:      29-dic-2026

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
   Test su parser e conversioni delle risposte. Non richiedono un server: le
   risposte arrivano da un transport finto, registrato come 'scripted'.

 History:
 - 29/12/2026 - prima versione (punti 17 e 18)
-----------------------------------------------------------------------------}

unit vmRedis.Protocol.Tests;

interface

uses
  DUnitX.TestFramework,
  System.SysUtils,
  vmRedis.Types,
  vmRedis.Client.Intf;

type
  [TestFixture]
  TvmRedisProtocolTests = class
  strict private
    // Client connesso al transport finto, che risponderà con aReplies
    function  ClientWithReplies(const aReplies: string): IvmRedisClient;
    procedure CheckMalformed(const aReply: string);
  public
    [Test]
    procedure Test_Integer_Invalid_RaisesAndDisconnects;
    [Test]
    procedure Test_BulkString_InvalidLength_RaisesAndDisconnects;
    [Test]
    procedure Test_Array_InvalidLength_RaisesAndDisconnects;
    [Test]
    procedure Test_Array_InvalidItem_RaisesAndDisconnects;
    [Test]
    procedure Test_ValidReplies_AreParsed;
    [Test]
    procedure Test_CommandError_KeepsConnection;
    [Test]
    procedure Test_AsInteger_Conversions;
    [Test]
    procedure Test_Float_InfiniteScore;
    [Test]
    procedure Test_Float_Invalid_Raises;
    [Test]
    procedure Test_Scan_UnexpectedReply_Raises;
    [Test]
    procedure Test_Multi_ReplyNotQueued_RaisesAndDisconnects;
  end;

implementation

uses
  vmRedis.Client,
  vmRedis.Connection.Config,
  vmRedis.Response,
  vmRedis.Transport.Intf,
  vmRedis.Transport.Base,
  vmRedis.Transport.Registry;

const
  SCRIPTED = 'scripted';

var
  gReplies: string;

type
  // Ignora i comandi e restituisce i byte di gReplies
  TScriptedTransport = class(TvmRedisBufferedTransport)
  strict private
    FData: TBytes;
    FPos: Integer;
  protected
    function  TransportName: string; override;
    procedure DoConnect; override;
    procedure DoDisconnect; override;
    procedure DoSend(const aData: TBytes); override;
    function  DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer; override;
  end;

{ TScriptedTransport }

function TScriptedTransport.TransportName: string;
begin
  Result := SCRIPTED;
end;

procedure TScriptedTransport.DoConnect;
begin
  FData := TEncoding.UTF8.GetBytes(gReplies);
  FPos := 0;
end;

procedure TScriptedTransport.DoDisconnect;
begin
  // Niente da chiudere
end;

procedure TScriptedTransport.DoSend(const aData: TBytes);
begin
  // I comandi non servono: le risposte sono già decise
end;

function TScriptedTransport.DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer;
begin
  Result := Length(FData) - FPos;
  if Result > aCount then
    Result := aCount;

  if Result > 0 then
    Move(FData[FPos], aBuffer[aOffset], Result);

  Inc(FPos, Result);
end;

{ TvmRedisProtocolTests }

function TvmRedisProtocolTests.ClientWithReplies(const aReplies: string): IvmRedisClient;
var
  lConfig: TvmRedisConnectionConfig;
begin
  gReplies := aReplies;

  Result := TvmRedisClient.New(lConfig, nil, SCRIPTED);
  Result.Connect;
end;

procedure TvmRedisProtocolTests.CheckMalformed(const aReply: string);
begin
  var lClient := ClientWithReplies(aReply + #13#10'+PONG'#13#10);

  Assert.WillRaise(
    procedure
    begin
      lClient.ExecuteCommand(['TEST']);
    end,
    EvmRedisProtocolException,
    'Risposta malformata non segnalata: ' + aReply
  );

  Assert.IsFalse(lClient.IsConnected, 'La connessione dovrebbe essere chiusa dopo ' + aReply);
end;

procedure TvmRedisProtocolTests.Test_Integer_Invalid_RaisesAndDisconnects;
begin
  CheckMalformed(':abc');
  CheckMalformed(':');
  CheckMalformed(':99999999999999999999');
end;

procedure TvmRedisProtocolTests.Test_BulkString_InvalidLength_RaisesAndDisconnects;
begin
  CheckMalformed('$abc');
  CheckMalformed('$-2');
end;

procedure TvmRedisProtocolTests.Test_Array_InvalidLength_RaisesAndDisconnects;
begin
  CheckMalformed('*abc');
  CheckMalformed('*-2');
end;

procedure TvmRedisProtocolTests.Test_Array_InvalidItem_RaisesAndDisconnects;
begin
  CheckMalformed('*2'#13#10':1'#13#10':x');
end;

procedure TvmRedisProtocolTests.Test_ValidReplies_AreParsed;
begin
  var lClient := ClientWithReplies(
    ':-5'#13#10 + '$-1'#13#10 + '*-1'#13#10 + '$0'#13#10#13#10 + '*0'#13#10 + '$3'#13#10'abc'#13#10);

  Assert.AreEqual<Int64>(-5, lClient.ExecuteCommand(['TEST']).AsInteger, 'Intero negativo');
  Assert.IsTrue(lClient.ExecuteCommand(['TEST']).IsNull, 'Bulk string null');
  Assert.IsTrue(lClient.ExecuteCommand(['TEST']).IsNull, 'Array null');

  var lEmpty := lClient.ExecuteCommand(['TEST']);
  Assert.IsFalse(lEmpty.IsNull, 'Una stringa vuota non è null');
  Assert.AreEqual('', lEmpty.AsString, 'Stringa vuota');

  Assert.AreEqual<Integer>(0, Length(lClient.ExecuteCommand(['TEST']).AsArray), 'Array vuoto');
  Assert.AreEqual('abc', lClient.ExecuteCommand(['TEST']).AsString, 'Bulk string');
end;

procedure TvmRedisProtocolTests.Test_CommandError_KeepsConnection;
begin
  // Un errore di Redis è una risposta valida: la connessione resta usabile
  var lClient := ClientWithReplies('-ERR prova'#13#10':7'#13#10);

  Assert.WillRaise(
    procedure
    begin
      lClient.ExecuteCommand(['TEST']);
    end,
    EvmRedisCommandException
  );

  Assert.IsTrue(lClient.IsConnected, 'La connessione dovrebbe restare aperta');
  Assert.AreEqual<Int64>(7, lClient.ExecuteCommand(['TEST']).AsInteger, 'Risposta successiva');
end;

procedure TvmRedisProtocolTests.Test_AsInteger_Conversions;
begin
  Assert.AreEqual<Int64>(42, TvmRedisResponseBuilder.CreateInteger(42).AsInteger, 'Intero');
  Assert.AreEqual<Int64>(42, TvmRedisResponseBuilder.CreateBulkString('42').AsInteger, 'Testo numerico');
  Assert.AreEqual<Int64>(0, TvmRedisResponseBuilder.CreateNullBulkString.AsInteger, 'Null vale 0');

  Assert.WillRaise(
    procedure
    begin
      TvmRedisResponseBuilder.CreateSimpleString('QUEUED').AsInteger;
    end,
    EvmRedisProtocolException, 'QUEUED non è un numero');

  Assert.WillRaise(
    procedure
    begin
      TvmRedisResponseBuilder.CreateArray(0).AsInteger;
    end,
    EvmRedisProtocolException, 'Un array non è un numero');

  Assert.WillRaise(
    procedure
    begin
      TvmRedisResponseBuilder.CreateError('ERR prova').AsInteger;
    end,
    EvmRedisCommandException, 'Un errore non deve diventare 0');
end;

procedure TvmRedisProtocolTests.Test_Float_InfiniteScore;
begin
  var lClient := ClientWithReplies('$3'#13#10'inf'#13#10'$4'#13#10'-inf'#13#10);

  Assert.IsTrue(lClient.ZScore('k', 'm').IsPositiveInfinity, 'inf');
  Assert.IsTrue(lClient.ZScore('k', 'm').IsNegativeInfinity, '-inf');
end;

procedure TvmRedisProtocolTests.Test_Float_Invalid_Raises;
begin
  var lClient := ClientWithReplies('$3'#13#10'abc'#13#10);

  Assert.WillRaise(
    procedure
    begin
      lClient.ZScore('k', 'm');
    end,
    EvmRedisProtocolException
  );
end;

procedure TvmRedisProtocolTests.Test_Scan_UnexpectedReply_Raises;
begin
  var lClient := ClientWithReplies('*0'#13#10);

  Assert.WillRaise(
    procedure
    begin
      lClient.Scan(0, '', 0);
    end,
    EvmRedisProtocolException,
    'Una risposta SCAN inattesa non deve sembrare la fine della scansione'
  );
end;

procedure TvmRedisProtocolTests.Test_Multi_ReplyNotQueued_RaisesAndDisconnects;
begin
  // Il server risponde OK a MULTI, ma poi esegue SET invece di accodarlo
  var lClient := ClientWithReplies('+OK'#13#10'+OK'#13#10);
  lClient.Multi;

  Assert.WillRaise(
    procedure
    begin
      lClient.SetValue('k', 'v');
    end,
    EvmRedisProtocolException
  );

  Assert.IsFalse(lClient.IsConnected, 'La connessione dovrebbe essere chiusa');
  Assert.IsFalse(lClient.IsInTransaction, 'La transazione non dovrebbe essere più aperta');
end;

initialization
  TvmRedisTransportRegistry.RegisterProvider(SCRIPTED,
    function(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger): IvmRedisTransport
    begin
      Result := TScriptedTransport.Create(aConfig, aLogger);
    end);

  TDUnitX.RegisterTestFixture(TvmRedisProtocolTests);

end.
