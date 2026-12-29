{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Transport.Base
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
   Classe base astratta per i transport (punto 20).

   Implementa tutto IvmRedisTransport una volta sola:
     - buffer di lettura con indice: ReadLine e ReadBytes non spostano i byte
       a ogni lettura (punto 14);
     - Connect con retry, AUTH, SELECT e CLIENT SETNAME. Una risposta di
       errore del server durante l'handshake (-WRONGPASS, -NOAUTH, -ERR)
       non viene ritentata;
     - pipeline;
     - politica sugli errori (punto 4): dopo un timeout di lettura, o un
       errore a metà risposta, la connessione viene chiusa. Una risposta in
       ritardo non può più essere letta come risposta del comando successivo.

   Le sottoclassi implementano solo quattro primitive:
     DoConnect, DoDisconnect, DoSend, DoReceive.

 History:
 - 22/12/2026 - prima versione (punti 14, 20 e 4 per i nuovi transport)
 - 29/12/2026 - anche synapse e grijjy derivano da questa classe; SocketAlive;
   KeepAliveIdleMs legge KeepAliveInterval dalla configurazione
-----------------------------------------------------------------------------}

unit vmRedis.Transport.Base;

interface

uses
  System.SysUtils, System.Classes,
  vmRedis.Types,
  vmRedis.Protocol,
  vmRedis.Transport.Intf,
  vmRedis.Connection.Config;

const
  // Intervallo tra una sonda keepalive TCP e la successiva
  KEEPALIVE_PROBE_MS = 10000;

type
  TvmRedisBufferedTransport = class abstract(TInterfacedObject, IvmRedisTransport)
  strict private
    const
      INITIAL_BUFFER_SIZE = 16 * 1024;
  strict private
    // Buffer di lettura: i byte validi non ancora consumati sono
    // FReadBuffer[FReadPos .. FReadEnd - 1]
    FReadBuffer: TBytes;
    FReadPos: Integer;
    FReadEnd: Integer;

    FConnected: Boolean;

    FPipelineBuffer: TMemoryStream;
    FPipelineCount: Integer;

    procedure EnsureConnected;
    procedure DropConnection;
    procedure ResetReadBuffer;
    procedure MakeRoomInReadBuffer;
    function  ReceiveChecked(var aBuffer: TBytes; aOffset, aCount: Integer): Integer;
    procedure FillReadBuffer;
    function  BufferedCount: Integer; inline;
    function  EffectiveReadTimeout: Integer;

    procedure ConnectOnce;
    procedure Handshake;
    function  ExpectOk(const aParts: array of string; const aWhat: string): string;
    procedure LogCommand(const aParts: array of string);
  protected
    FConfig: TvmRedisConnectionConfig;
    FLogger: IvmRedisLogger;

    procedure Log(const aMessage: string; aIsError: Boolean = False);

    // Nome del transport, usato nei messaggi di log
    function  TransportName: string; virtual; abstract;

    // Apre la connessione TCP (ed eventualmente TLS). Solleva un'eccezione
    // se non riesce.
    procedure DoConnect; virtual; abstract;

    // Chiude la connessione e libera le risorse del socket. Deve funzionare
    // anche se la connessione è già chiusa o non è mai stata aperta, e non
    // deve sollevare eccezioni.
    procedure DoDisconnect; virtual; abstract;

    // Invia tutti i byte di aData. Solleva un'eccezione in caso di errore.
    procedure DoSend(const aData: TBytes); virtual; abstract;

    // Legge al massimo aCount byte in aBuffer[aOffset..], aspettando al
    // massimo aTimeoutMs millisecondi (-1 = senza limite).
    // Restituisce il numero di byte letti, 0 se è scaduto il timeout.
    // Solleva un'eccezione se il server ha chiuso la connessione o in caso
    // di errore.
    function  DoReceive(var aBuffer: TBytes; aOffset, aCount, aTimeoutMs: Integer): Integer; virtual; abstract;

    // False se il transport sa già che il socket è caduto, senza fare I/O.
    // Solo chi riceve notifiche asincrone (grijjy) deve ridefinirla
    function  SocketAlive: Boolean; virtual;

    // Millisecondi di silenzio prima della prima sonda keepalive TCP
    // (KeepAliveInterval, in secondi)
    function  KeepAliveIdleMs: Integer;
  public
    constructor Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
    destructor Destroy; override;

    { IvmRedisTransport }
    procedure Connect;
    procedure Disconnect;
    function  IsConnected: Boolean;
    procedure Send(const aData: TBytes);
    procedure SendCommand(const aParts: array of string);
    procedure PipelineCommand(const aParts: array of string);
    function  FlushPipeline: TBytes;
    function  IsPipelining: Boolean;

    { IvmRedisDataReader }
    function ReadLine: string;
    function ReadBytes(aCount: Integer): TBytes;

    // Aspetta dati dal server per al massimo aTimeoutMs, senza considerare
    // la scadenza un errore. La usa il listener Pub/Sub (punto 5).
    function WaitForData(aTimeoutMs: Integer): Boolean;
  end;

implementation

type
  // Il server ha risposto con un errore durante l'handshake (AUTH o SELECT):
  // ritentare non serve.
  EvmRedisHandshakeRejected = class(EvmRedisConnectionException);

{ TvmRedisBufferedTransport }

constructor TvmRedisBufferedTransport.Create(const aConfig: TvmRedisConnectionConfig; const aLogger: IvmRedisLogger);
begin
  inherited Create;
  aConfig.Validate;

  FConfig := aConfig;
  FLogger := aLogger;

  SetLength(FReadBuffer, INITIAL_BUFFER_SIZE);
  FPipelineBuffer := TMemoryStream.Create;
end;

destructor TvmRedisBufferedTransport.Destroy;
begin
  // Disconnect chiama DoDisconnect: le sottoclassi devono liberare i propri
  // oggetti DOPO inherited, così il socket esiste ancora qui
  Disconnect;
  FPipelineBuffer.Free;
  inherited;
end;

procedure TvmRedisBufferedTransport.Log(const aMessage: string; aIsError: Boolean);
begin
  if not Assigned(FLogger) then
    Exit;

  if aIsError then
    FLogger.LogError(TransportName + ': ' + aMessage)
  else
    FLogger.LogInfo(TransportName + ': ' + aMessage);
end;

procedure TvmRedisBufferedTransport.LogCommand(const aParts: array of string);
begin
  if not Assigned(FLogger) or (Length(aParts) = 0) then
    Exit;

  var lIsAuth := SameText(aParts[0], 'AUTH');
  var lBuilder := TStringBuilder.Create;
  try
    for var I := Low(aParts) to High(aParts) do
    begin
      if I > Low(aParts) then
        lBuilder.Append(' ');

      if lIsAuth and (I > Low(aParts)) then
        lBuilder.Append('***')
      else
        lBuilder.Append(aParts[I]);
    end;

    FLogger.LogCommand(lBuilder.ToString);
  finally
    lBuilder.Free;
  end;
end;

// ---------------------------------------------------------------------------
// Stato della connessione
// ---------------------------------------------------------------------------

procedure TvmRedisBufferedTransport.EnsureConnected;
begin
  if not FConnected then
    raise EvmRedisConnectionException.Create('Non connesso al server Redis');
end;

procedure TvmRedisBufferedTransport.DropConnection;
begin
  FConnected := False;

  DoDisconnect;

  ResetReadBuffer;

  if Assigned(FPipelineBuffer) then
    FPipelineBuffer.Clear;
  FPipelineCount := 0;
end;

function TvmRedisBufferedTransport.IsConnected: Boolean;
begin
  Result := FConnected and SocketAlive;
end;

function TvmRedisBufferedTransport.SocketAlive: Boolean;
begin
  Result := True;
end;

function TvmRedisBufferedTransport.KeepAliveIdleMs: Integer;
begin
  if FConfig.KeepAliveInterval > 0 then
    Result := FConfig.KeepAliveInterval * 1000
  else
    Result := DEFAULT_KEEPALIVE_INTERVAL * 1000;
end;

// ---------------------------------------------------------------------------
// Connessione e handshake
// ---------------------------------------------------------------------------

procedure TvmRedisBufferedTransport.Connect;
var
  lAttempt: Integer;
begin
  if IsConnected then
    Exit;

  lAttempt := 0;

  while True do
  begin
    try
      ConnectOnce;
      Log(Format('connesso a %s:%d', [FConfig.Host, FConfig.Port]));
      Exit;
    except
      on E: EvmRedisHandshakeRejected do
      begin
        DropConnection;
        Log(E.Message, True);
        raise;
      end;
      on E: Exception do
      begin
        DropConnection;
        Inc(lAttempt);

        if lAttempt > FConfig.MaxRetries then
        begin
          Log(Format('connessione fallita dopo %d tentativi', [lAttempt]), True);
          raise EvmRedisConnectionException.CreateFmt(
            'Impossibile connettersi a Redis (%s:%d) dopo %d tentativi. Errore: %s',
            [FConfig.Host, FConfig.Port, lAttempt, E.Message]);
        end;

        Log(Format('tentativo %d fallito (%s), riprovo...', [lAttempt, E.Message]), True);
        Sleep(FConfig.RetryDelayMs * lAttempt);
      end;
    end;
  end;
end;

procedure TvmRedisBufferedTransport.ConnectOnce;
begin
  ResetReadBuffer;

  DoConnect;
  FConnected := True;

  Handshake;
end;

function TvmRedisBufferedTransport.ExpectOk(const aParts: array of string; const aWhat: string): string;
begin
  SendCommand(aParts);
  Result := ReadLine;

  if Result.StartsWith('-') then
    raise EvmRedisHandshakeRejected.CreateFmt('%s rifiutato dal server: %s', [aWhat, Result.Substring(1)]);

  if not Result.StartsWith('+') then
    raise EvmRedisProtocolException.CreateFmt('Risposta inattesa a %s: %s', [aWhat, Result]);
end;

procedure TvmRedisBufferedTransport.Handshake;
begin
  var lUsername := FConfig.Username.Trim;
  var lPassword := FConfig.Password.Trim;

  if lUsername <> '' then
    ExpectOk(['AUTH', lUsername, lPassword], 'AUTH')
  else if lPassword <> '' then
    ExpectOk(['AUTH', lPassword], 'AUTH');

  if FConfig.Database <> 0 then
    ExpectOk(['SELECT', IntToStr(FConfig.Database)], 'SELECT');

  // CLIENT SETNAME non è essenziale: un rifiuto viene solo registrato.
  // Un timeout o un errore di rete invece si propaga, perché la connessione
  // a quel punto è già stata chiusa.
  var lClientName := FConfig.ClientName.Trim;
  if lClientName <> '' then
  begin
    try
      ExpectOk(['CLIENT', 'SETNAME', lClientName], 'CLIENT SETNAME');
    except
      on E: EvmRedisHandshakeRejected do
        Log(E.Message, True);
    end;
  end;
end;

procedure TvmRedisBufferedTransport.Disconnect;
begin
  if FConnected then
  begin
    // QUIT senza aspettare il +OK: con ReadTimeout = 0 la lettura non avrebbe
    // limite, e un server che non risponde bloccherebbe Disconnect (e quindi
    // il distruttore). La connessione viene chiusa subito dopo comunque
    try
      SendCommand(['QUIT']);
    except
      on E: Exception do
        Log('errore durante QUIT: ' + E.Message, True);
    end;
  end;

  DropConnection;
end;

// ---------------------------------------------------------------------------
// Invio
// ---------------------------------------------------------------------------

procedure TvmRedisBufferedTransport.Send(const aData: TBytes);
begin
  EnsureConnected;

  if Length(aData) = 0 then
    Exit;

  try
    DoSend(aData);
  except
    on E: Exception do
    begin
      DropConnection;
      Log('errore invio dati: ' + E.Message, True);
      raise EvmRedisConnectionException.Create('Errore invio comando: ' + E.Message);
    end;
  end;
end;

procedure TvmRedisBufferedTransport.SendCommand(const aParts: array of string);
begin
  LogCommand(aParts);
  Send(TvmRedisCommandSerializer.Serialize(aParts));
end;

// ---------------------------------------------------------------------------
// Pipeline
// ---------------------------------------------------------------------------

procedure TvmRedisBufferedTransport.PipelineCommand(const aParts: array of string);
begin
  EnsureConnected;

  var lData := TvmRedisCommandSerializer.Serialize(aParts);
  if Length(lData) > 0 then
    FPipelineBuffer.WriteBuffer(lData[0], Length(lData));

  Inc(FPipelineCount);

  if Assigned(FLogger) then
    FLogger.LogDebug(Format('Pipeline buffer: %d comandi accodati', [FPipelineCount]));
end;

function TvmRedisBufferedTransport.FlushPipeline: TBytes;
begin
  if FPipelineCount = 0 then
    Exit(nil);

  var lCount := FPipelineCount;

  SetLength(Result, FPipelineBuffer.Size);
  FPipelineBuffer.Position := 0;
  FPipelineBuffer.ReadBuffer(Result[0], FPipelineBuffer.Size);

  FPipelineBuffer.Clear;
  FPipelineCount := 0;

  Send(Result);

  if Assigned(FLogger) then
    FLogger.LogDebug(Format('Pipeline flushed: %d comandi inviati', [lCount]));
end;

function TvmRedisBufferedTransport.IsPipelining: Boolean;
begin
  Result := FPipelineCount > 0;
end;

// ---------------------------------------------------------------------------
// Buffer di lettura
// ---------------------------------------------------------------------------

function TvmRedisBufferedTransport.BufferedCount: Integer;
begin
  Result := FReadEnd - FReadPos;
end;

procedure TvmRedisBufferedTransport.ResetReadBuffer;
begin
  FReadPos := 0;
  FReadEnd := 0;
end;

function TvmRedisBufferedTransport.EffectiveReadTimeout: Integer;
begin
  // ReadTimeout = 0 significa "nessun limite", come per Synapse
  if FConfig.ReadTimeout > 0 then
    Result := FConfig.ReadTimeout
  else
    Result := -1;
end;

procedure TvmRedisBufferedTransport.MakeRoomInReadBuffer;
begin
  // Spazio libero in coda: niente da fare
  if FReadEnd < Length(FReadBuffer) then
    Exit;

  // Buffer pieno: sposta in testa i byte non ancora consumati. Il costo è
  // proporzionale ai soli byte in attesa
  if FReadPos > 0 then
  begin
    var lPending := BufferedCount;

    if lPending > 0 then
      Move(FReadBuffer[FReadPos], FReadBuffer[0], lPending);

    FReadPos := 0;
    FReadEnd := lPending;
  end;

  // Buffer pieno (una riga più lunga del buffer): raddoppia
  if FReadEnd = Length(FReadBuffer) then
    SetLength(FReadBuffer, Length(FReadBuffer) * 2);
end;

function TvmRedisBufferedTransport.ReceiveChecked(var aBuffer: TBytes; aOffset, aCount: Integer): Integer;
begin
  try
    Result := DoReceive(aBuffer, aOffset, aCount, EffectiveReadTimeout);
  except
    on E: Exception do
    begin
      DropConnection;
      Log('errore lettura: ' + E.Message, True);
      raise EvmRedisConnectionException.Create('Errore lettura risposta: ' + E.Message);
    end;
  end;

  if Result <= 0 then
  begin
    // Punto 4: la risposta potrebbe arrivare dopo e verrebbe letta come
    // risposta del comando successivo. Si chiude la connessione.
    DropConnection;
    Log('timeout lettura risposta, connessione chiusa', True);
    raise EvmRedisTimeoutException.Create('Timeout lettura risposta dal server Redis');
  end;
end;

procedure TvmRedisBufferedTransport.FillReadBuffer;
begin
  MakeRoomInReadBuffer;

  var lRead := ReceiveChecked(FReadBuffer, FReadEnd, Length(FReadBuffer) - FReadEnd);
  Inc(FReadEnd, lRead);
end;

function TvmRedisBufferedTransport.ReadLine: string;
var
  lScanned: Integer;
  lEol: Integer;
begin
  EnsureConnected;

  // lScanned conta i byte già controllati a partire da FReadPos, così dopo
  // ogni FillReadBuffer si cerca il CRLF solo nei byte nuovi
  lScanned := 0;
  lEol := -1;

  while lEol < 0 do
  begin
    for var I := FReadPos + lScanned to FReadEnd - 2 do
    begin
      if (FReadBuffer[I] = 13) and (FReadBuffer[I + 1] = 10) then
      begin
        lEol := I;
        Break;
      end;
    end;

    if lEol < 0 then
    begin
      // l'ultimo byte potrebbe essere il CR di un CRLF diviso in due letture
      if BufferedCount > 1 then
        lScanned := BufferedCount - 1;

      FillReadBuffer;
    end;
  end;

  Result := TEncoding.UTF8.GetString(FReadBuffer, FReadPos, lEol - FReadPos);

  FReadPos := lEol + 2;
  if FReadPos = FReadEnd then
    ResetReadBuffer;

  if Assigned(FLogger) then
    FLogger.LogResponse(Result);
end;

function TvmRedisBufferedTransport.ReadBytes(aCount: Integer): TBytes;
var
  lCopied: Integer;
begin
  EnsureConnected;

  SetLength(Result, aCount);
  lCopied := 0;

  while lCopied < aCount do
  begin
    // Prima i byte già nel buffer
    var lChunk := BufferedCount;
    if lChunk > aCount - lCopied then
      lChunk := aCount - lCopied;

    if lChunk > 0 then
    begin
      Move(FReadBuffer[FReadPos], Result[lCopied], lChunk);
      Inc(FReadPos, lChunk);
      Inc(lCopied, lChunk);

      if FReadPos = FReadEnd then
        ResetReadBuffer;
    end;

    if lCopied < aCount then
    begin
      // Valori grandi: si legge direttamente nel risultato, senza passare
      // dal buffer. Valori piccoli: si riempie il buffer, che probabilmente
      // contiene già anche il CRLF e la risposta successiva
      if aCount - lCopied >= Length(FReadBuffer) then
        Inc(lCopied, ReceiveChecked(Result, lCopied, aCount - lCopied))
      else
        FillReadBuffer;
    end;
  end;
end;

function TvmRedisBufferedTransport.WaitForData(aTimeoutMs: Integer): Boolean;
begin
  EnsureConnected;

  if BufferedCount > 0 then
    Exit(True);

  MakeRoomInReadBuffer;

  var lRead: Integer;
  try
    lRead := DoReceive(FReadBuffer, FReadEnd, Length(FReadBuffer) - FReadEnd, aTimeoutMs);
  except
    on E: Exception do
    begin
      DropConnection;
      raise EvmRedisConnectionException.Create('Errore lettura: ' + E.Message);
    end;
  end;

  Inc(FReadEnd, lRead);
  Result := lRead > 0;
end;

end.
