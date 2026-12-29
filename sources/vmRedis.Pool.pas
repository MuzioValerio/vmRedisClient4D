{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Pool
 Copyright (C) 2025-2026 Muzio Valerio
 Author:    VMuzio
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

 - Updated:   2026 - Fix SELECT database nelle connessioni pooled

 - Cambiamento principale:
    TvmPooledConnection ora traccia il database corrente.
    AcquireConnection verifica che la connessione sia sul db corretto
    e, se necessario, invia SELECT prima di restituirla al chiamante.
    Questo evita che connessioni rilasciate dopo un SELECT rimangano
    sul db sbagliato per il consumer successivo.

 - Updated:   08/11/2026 - Correzioni v2.1

 - Cambiamenti principali:
    Il database corrente non è più tracciato nel pool ma nel client
    (IvmRedisClient.CurrentDb), così anche un Select fatto dal chiamante
    viene visto da EnsureDatabase (#3).
    ReleaseConnection distrugge la connessione se MULTI, WATCH o una
    pipeline sono rimasti aperti (#3).
    Nuova opzione TvmRedisPoolConfig.ResetOnRelease: RESET a ogni rilascio
    (Redis 6.2+), con ripristino di AUTH e CLIENT SETNAME (#3).
    TvmRedisConnectionPool.New passa il transport richiesto (#1).
    CleanupIdleConnections: risolto use-after-free e conteggio del
    minimo di connessioni (#2).
    InternalAcquire: se EnsureDatabase fallisce la connessione viene
    distrutta invece di restare InUse per sempre (#6).
 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
 - Updated:   29/11/2026 - TvmPooledRedisClient: class operator Assign che
   trasferisce la proprietà della connessione, così una copia del record
   non la rilascia due volte (#11)
 - Updated:   29/11/2026 - Validazione delle connessioni (#12, parte di #13):
   IsHealthy controlla solo IsConnected, senza I/O; Validate fa un solo PING.
   Il PING si fa in acquisizione, fuori dal lock, solo sulle connessioni
   inattive da più di ValidationInterval; se fallisce la connessione viene
   distrutta. Le connessioni disconnesse vengono rimosse davvero e liberano
   lo slot. CleanupIdleConnections non gira più a ogni rilascio ma al massimo
   una volta ogni ValidationInterval (CleanupIfDue). Rimossi ValidateConnections
   e la soglia di 3 errori: ErrorCount resta solo come informazione.
 - Updated:   30/11/2026 - Nessun I/O di rete sotto il lock del pool (#13):
   CreateConnection fuori dal lock con slot riservati (FPendingCreations,
   CreateReservedConnection); ResetState al rilascio fuori dal lock;
   FWaitingRequests con TInterlocked, TotalAcquired e AverageAcquireTimeMs
   aggiornati sotto il lock.
 - Updated:   29/12/2026 - Shutdown distrugge solo le connessioni libere;
   quelle in uso le distrugge ReleaseConnection, così ResetState, PING e
   SELECT fuori dal lock non lavorano su oggetti liberati. InternalAcquire
   non attende e non consegna connessioni durante lo shutdown. Destroy non
   va più in AV se il costruttore fallisce in Validate (#39).
   TvmRedisPoolConfig.Validate solleva EvmRedisConfigException (#21)
-----------------------------------------------------------------------------}

unit vmRedis.Pool;

interface

uses
  System.SysUtils, System.Classes, System.Generics.Collections,
  System.SyncObjs, System.DateUtils,
  vmRedis.Types,
  vmRedis.Client.Intf,
  vmRedis.Client,
  vmRedis.Connection.Config;

type
  // ============================================================================
  // Configurazione pool
  // ============================================================================
  TvmRedisPoolConfig = record
    MinConnections: Integer;      // Minimo connessioni da mantenere
    MaxConnections: Integer;      // Massimo connessioni consentite
    AcquireTimeout: Integer;      // Timeout per ottenere una connessione (ms)
    IdleTimeout: Integer;         // Timeout prima di chiudere connessioni idle (ms)
    ValidationInterval: Integer;  // Intervallo validazione connessioni (ms)
    EnableHealthCheck: Boolean;   // Abilita controlli di salute
    ResetOnRelease: Boolean;      // RESET a ogni rilascio (Redis 6.2+), +1 round trip.

    class operator Initialize(out Dest: TvmRedisPoolConfig);
    class operator Finalize(var Dest: TvmRedisPoolConfig);
    class operator Assign(var Dest: TvmRedisPoolConfig; const [ref] Src: TvmRedisPoolConfig);

    procedure Validate;
  end;

  // Statistiche del pool
  
  TvmRedisPoolStats = record
    TotalConnections: Integer;     // Totale connessioni nel pool
    ActiveConnections: Integer;    // Connessioni in uso
    IdleConnections: Integer;      // Connessioni disponibili
    WaitingRequests: Integer;      // Richieste in attesa
    TotalAcquired: Int64;          // Totale acquisizioni
    TotalReleased: Int64;          // Totale rilasci
    TotalCreated: Int64;           // Totale connessioni create
    TotalDestroyed: Int64;         // Totale connessioni distrutte
    TotalErrors: Int64;            // Totale errori
    AverageAcquireTimeMs: Double;  // Tempo medio acquisizione
    
    function ToString: string;
  end;

  // Forward declaration
  TvmRedisConnectionPool = class;

  // ============================================================================
  // Connessione pooled - wrappa un IvmRedisClient con metadati
  // ============================================================================
  TvmPooledConnection = class(TObject)
  private
    FClient: IvmRedisClient;
    FRedisConfig: TvmRedisConnectionConfig;
    FPool: TvmRedisConnectionPool;
    FCreatedAt: TDateTime;
    FLastUsedAt: TDateTime;
    FInUse: Boolean;
    FLock: TCriticalSection;
    FUseCount: Int64;
    FErrorCount: Integer;
    function GetIsHealthy: Boolean;
    function GetIdleTimeMs: Int64;
    function GetCurrentDb: Integer;
  public
    constructor Create(aPool: TvmRedisConnectionPool; const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger; aTransport: string = 'synapse');
        reintroduce;
    destructor Destroy; override;

    procedure MarkAsUsed;
    procedure MarkAsIdle;
    function  TryAcquire: Boolean;
    procedure Release;
    function  Validate: Boolean;
    procedure ResetErrorCount;
    /// Assicura che la connessione sia sul database richiesto
    procedure EnsureDatabase(aDb: Integer);
    function ResetState: Boolean;

    property Client: IvmRedisClient read FClient;
    property InUse: Boolean read FInUse;
    property IsHealthy: Boolean read GetIsHealthy;
    property IdleTimeMs: Int64 read GetIdleTimeMs;
    property UseCount: Int64 read FUseCount;
    property ErrorCount: Integer read FErrorCount;
    property CreatedAt: TDateTime read FCreatedAt;
    property LastUsedAt: TDateTime read FLastUsedAt;
    property CurrentDb: Integer read GetCurrentDb;
  end;

  // ============================================================================
  // Interfaccia pool
  // ============================================================================
  IvmRedisConnectionPool = interface
  ['{F1E2D3C4-B5A6-9786-5432-1098FEDCBA76}']
    procedure Initialize;
    procedure Shutdown;

    function  AcquireConnection: IvmRedisClient;
    /// AcquireConnectionOnDb: acquisisce una connessione già posizionata sul db specificato
    function  AcquireConnectionOnDb(aDb: Integer): IvmRedisClient;
    procedure ReleaseConnection(aClient: IvmRedisClient);

    function  GetStats: TvmRedisPoolStats;
    procedure LogStats;
    function  GetConfig: TvmRedisPoolConfig;
  end;

  // ============================================================================
  // Implementazione pool
  // ============================================================================
  TvmRedisConnectionPool = class(TInterfacedObject, IvmRedisConnectionPool)
  strict private
    FConfig: TvmRedisPoolConfig;
    FRedisConfig: TvmRedisConnectionConfig;
    FLogger: IvmRedisLogger;
    FConnections: TObjectList<TvmPooledConnection>;
    FLock: TCriticalSection;
    FWaitingRequests: Integer;
    FStats: TvmRedisPoolStats;
    FInitialized: Boolean;
    FShutdown: Boolean;
    FTransport: string;
    FLastCleanupAt: TDateTime;
    FPendingCreations: Integer;

    function CreateConnection: TvmPooledConnection;
    procedure DestroyConnection(aConnection: TvmPooledConnection);
    function FindIdleConnection(out aNeedsValidation: Boolean): TvmPooledConnection;
    function CanCreateNewConnection: Boolean;
    procedure EnsureMinConnections;
    procedure CleanupIdleConnections;
    procedure CleanupIfDue;
    procedure UpdateAcquireTime(aTimeMs: Int64);
    // Acquisisce internamente, opzionalmente riposizionando il db
    function InternalAcquire(aDb: Integer = -1): IvmRedisClient;
    function CreateReservedConnection: TvmPooledConnection;
  private
    procedure Initialize;
    procedure Shutdown;
    function AcquireConnection: IvmRedisClient;
    function AcquireConnectionOnDb(aDb: Integer): IvmRedisClient;
    procedure ReleaseConnection(aClient: IvmRedisClient);
    function GetStats: TvmRedisPoolStats;
    procedure LogStats;
    function GetConfig: TvmRedisPoolConfig;

    constructor Create(const aPoolConfig: TvmRedisPoolConfig; const aRedisConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; aTransport: string =
        'synapse'); reintroduce;
  public
    destructor Destroy; override;
    class function New(const aPoolConfig: TvmRedisPoolConfig; const aRedisConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil; aTransport: string =
        'synapse'): IvmRedisConnectionPool;
  end;

  // ============================================================================
  // STEP 4: HELPER PER USO SEMPLIFICATO
  // ============================================================================

  // Helper per eseguire operazioni con gestione automatica acquire/release
  TvmRedisPoolHelper = class(TObject)
  public
    // Esegue una funzione con una connessione dal pool
    class function Execute<T>(aPool: IvmRedisConnectionPool; aFunc: TFunc<IvmRedisClient, T>): T; overload;

    // Esegue una procedura con una connessione dal pool
    class procedure Execute(aPool: IvmRedisConnectionPool; aProc: TProc<IvmRedisClient>); overload;
  end;

  PvmPooledRedisClient = ^TvmPooledRedisClient;

  // Classe per gestione pooled connection con try-finally automatico.
  // Una copia trasferisce la proprietà della connessione: la destinazione
  // la possiede, la sorgente no. Passarlo solo come const o var: un
  // parametro per valore prende la connessione e la rilascia all'uscita.
  TvmPooledRedisClient = record
    Pool: IvmRedisConnectionPool;
    Client: IvmRedisClient;
    Acquired: Boolean;

    constructor Create(aPool: IvmRedisConnectionPool);
    procedure Release;
    class operator Initialize(out Dest: TvmPooledRedisClient);
    class operator Finalize(var Dest: TvmPooledRedisClient);
    class operator Assign(var Dest: TvmPooledRedisClient;
      const [ref] Src: TvmPooledRedisClient);
  end;

  // ============================================================================
  // STEP 5: HELPER PER USO THREAD
  // ============================================================================
  TvmRedisThreadHelper = class
  public
    /// Esegue n operazioni su una connessione dal pool in un thread worker.
    /// Utile per test di carico e verifica della thread-safety del pool.
    class procedure WorkerThread(aPool: IvmRedisConnectionPool; aThreadNum: Integer; aIterations: Integer = 10);
  end;

implementation

uses
  System.Math;

{ TvmRedisPoolConfig }

class operator TvmRedisPoolConfig.Initialize(out Dest: TvmRedisPoolConfig);
begin
  Dest.MinConnections := 2;          // Mantiene almeno 2 connessioni
  Dest.MaxConnections := 10;         // Max 10 connessioni
  Dest.AcquireTimeout := 5000;       // 5 secondi per ottenere connessione
  Dest.IdleTimeout := 300000;        // 5 minuti idle prima di chiudere
  Dest.ValidationInterval := 30000;  // Valida ogni 30 secondi
  Dest.EnableHealthCheck := True;
  Dest.ResetOnRelease := False;
end;

class operator TvmRedisPoolConfig.Finalize(var Dest: TvmRedisPoolConfig);
begin
  // Pulizia se necessaria (opzionale per questo caso)
end;

class operator TvmRedisPoolConfig.Assign(var Dest: TvmRedisPoolConfig; const [ref] Src: TvmRedisPoolConfig);
begin
  Dest.MinConnections := Src.MinConnections;
  Dest.MaxConnections := Src.MaxConnections;
  Dest.AcquireTimeout := Src.AcquireTimeout;
  Dest.IdleTimeout := Src.IdleTimeout;
  Dest.ValidationInterval := Src.ValidationInterval;
  Dest.EnableHealthCheck := Src.EnableHealthCheck;
  Dest.ResetOnRelease := Src.ResetOnRelease;
end;

procedure TvmRedisPoolConfig.Validate;
begin
  if MinConnections < 0 then
    raise EvmRedisConfigException.Create('MinConnections deve essere >= 0');

  if MaxConnections < MinConnections then
    raise EvmRedisConfigException.Create('MaxConnections deve essere >= MinConnections');

  if AcquireTimeout <= 0 then
    raise EvmRedisConfigException.Create('AcquireTimeout deve essere > 0');

  if IdleTimeout <= 0 then
    raise EvmRedisConfigException.Create('IdleTimeout deve essere > 0');

  if ValidationInterval <= 0 then
    raise EvmRedisConfigException.Create('ValidationInterval deve essere > 0');
end;

{ TvmRedisPoolStats }

function TvmRedisPoolStats.ToString: string;
begin
  var lBuilder := TStringBuilder.Create;
  try
    lBuilder.AppendLine('Redis Pool Statistics').
      AppendFormat('  Total Connections: %d', [TotalConnections]).AppendLine.
      AppendFormat('  Active: %d | Idle: %d | Waiting: %d', [ActiveConnections, IdleConnections, WaitingRequests]).AppendLine.
      Append('  Lifetime Stats:').AppendLine.
      AppendFormat('    Acquired: %d | Released: %d', [TotalAcquired, TotalReleased]).AppendLine.
      AppendFormat('    Created: %d | Destroyed: %d', [TotalCreated, TotalDestroyed]).AppendLine.
      AppendFormat('    Errors: %d', [TotalErrors]).AppendLine.
      AppendFormat('  Avg Acquire Time: %.2f ms', [AverageAcquireTimeMs]);
    Result := lBuilder.ToString;
  finally
    FreeAndNil(lBuilder);
  end;
end;

{ TvmPooledConnection }

constructor TvmPooledConnection.Create(aPool: TvmRedisConnectionPool; const aConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger; aTransport: string =
    'synapse');
begin
  inherited Create;
  FPool := aPool;
  FLock := TCriticalSection.Create;
  FCreatedAt := Now;
  FLastUsedAt := Now;
  FInUse := False;
  FUseCount := 0;
  FErrorCount := 0;

  // Crea e connette il client Redis
  FRedisConfig := aConfig;
  FClient := TvmRedisClient.New(aConfig, aLogger, aTransport);
  FClient.Connect;
end;

destructor TvmPooledConnection.Destroy;
begin
  try
    if Assigned(FClient) then
    begin
      try
        FClient.Disconnect;
      except
        // Ignoro gli errori durante la disconnessione
      end;
    end;
  finally
    FLock.Free;
    inherited;
  end;
end;

function TvmPooledConnection.GetIsHealthy: Boolean;
begin
  // Controllo economico, senza I/O: il PING lo fa Validate, e solo
  // sulle connessioni inattive da più di ValidationInterval (#12)
  try
    Result := Assigned(FClient) and FClient.IsConnected;
  except
    Result := False;
  end;
end;

function TvmPooledConnection.GetIdleTimeMs: Int64;
begin
  Result := MilliSecondsBetween(Now, FLastUsedAt);
end;

procedure TvmPooledConnection.EnsureDatabase(aDb: Integer);
begin
  if aDb < 0 then // -1 = non importa il db
    Exit;
  if FClient.CurrentDb = aDb then // già sul db corretto
    Exit;

  try
    FClient.Select(aDb);
  except
    on E: Exception do
      raise EvmRedisConnectionException.CreateFmt('Impossibile selezionare database %d nella connessione pooled: %s', [aDb, E.Message]);
  end;
end;

procedure TvmPooledConnection.MarkAsUsed;
begin
  FLock.Enter;
  try
    FInUse := True;
    FLastUsedAt := Now;
    Inc(FUseCount);
  finally
    FLock.Leave;
  end;
end;

procedure TvmPooledConnection.MarkAsIdle;
begin
  FLock.Enter;
  try
    FInUse := False;
    FLastUsedAt := Now;
  finally
    FLock.Leave;
  end;
end;

function TvmPooledConnection.TryAcquire: Boolean;
begin
  FLock.Enter;
  try
    if not FInUse then
    begin
      MarkAsUsed;
      Result := True;
    end
    else
      Result := False;
  finally
    FLock.Leave;
  end;
end;

procedure TvmPooledConnection.Release;
begin
  MarkAsIdle;
end;

function TvmPooledConnection.Validate: Boolean;
begin
  FLock.Enter;
  try
    // Un solo round trip: PING (Ping intercetta le eccezioni e restituisce False)
    Result := IsHealthy and FClient.Ping;

    if not Result then
      Inc(FErrorCount)
    else
      FErrorCount := 0;
  finally
    FLock.Leave;
  end;
end;

procedure TvmPooledConnection.ResetErrorCount;
begin
  FLock.Enter;
  try
    FErrorCount := 0;
  finally
    FLock.Leave;
  end;
end;

function TvmPooledConnection.ResetState: Boolean;
begin
  try
    // RESET (Redis 6.2+): annulla MULTI/WATCH, esce da Pub/Sub, torna al db 0.
    // Passa da ExecuteAndParse: il client aggiorna da solo CurrentDb a 0.
    if FClient.ExecuteCommand(['RESET']).AsString <> 'RESET' then
      Exit(False);

    // RESET annulla anche AUTH: va rifatta come in Connect del transport
    if FRedisConfig.Username.Trim <> '' then
      FClient.ExecuteCommand(['AUTH', FRedisConfig.Username.Trim, FRedisConfig.Password.Trim])
    else if FRedisConfig.Password.Trim <> '' then
      FClient.ExecuteCommand(['AUTH', FRedisConfig.Password.Trim]);

    // ...e il nome del client
    if FRedisConfig.ClientName.Trim <> '' then
      FClient.ExecuteCommand(['CLIENT', 'SETNAME', FRedisConfig.ClientName.Trim]);

    Result := True;
  except
    Result := False;   // errore, AUTH rifiutata o Redis < 6.2: la connessione va distrutta
  end;
end;

function TvmPooledConnection.GetCurrentDb: Integer;
begin
  Result := FClient.CurrentDb;
end;

{ TvmRedisConnectionPool }

class function TvmRedisConnectionPool.New(const aPoolConfig: TvmRedisPoolConfig; const aRedisConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil;
    aTransport: string = 'synapse'): IvmRedisConnectionPool;
begin
  Result := TvmRedisConnectionPool.Create(aPoolConfig, aRedisConfig, aLogger, aTransport);
end;

constructor TvmRedisConnectionPool.Create(const aPoolConfig: TvmRedisPoolConfig; const aRedisConfig: TvmRedisConnectionConfig; aLogger: IvmRedisLogger = nil;
    aTransport: string = 'synapse');
begin
  inherited Create;

  // Valida configurazioni
  aPoolConfig.Validate;
  aRedisConfig.Validate;

  FConfig := aPoolConfig;
  FRedisConfig := aRedisConfig;
  FLogger := aLogger;
  FTransport := aTransport;
  FConnections := TObjectList<TvmPooledConnection>.Create(True); // OwnsObjects
  FLock := TCriticalSection.Create;
  FWaitingRequests := 0;
  FInitialized := False;
  FShutdown := False;

  // Inizializza statistiche
  FillChar(FStats, SizeOf(FStats), 0);

  if Assigned(FLogger) then
    FLogger.LogInfo('Redis Connection Pool creato');
end;

destructor TvmRedisConnectionPool.Destroy;
begin
  // Costruttore fallito in Validate: FLock e FConnections non esistono ancora
  if Assigned(FLock) then
    Shutdown;

  // Connessioni prese e mai restituite: le libera la lista (OwnsObjects) (#39)
  if Assigned(FConnections) and (FConnections.Count > 0) and Assigned(FLogger) then
    FLogger.LogWarning(Format('Pool distrutto con %d connessioni mai rilasciate', [FConnections.Count]));

  if Assigned(FConnections) then
    FreeAndNil(FConnections);

  if Assigned(FLock) then
    FreeAndNil(FLock);

  inherited Destroy;
end;

function TvmRedisConnectionPool.GetConfig: TvmRedisPoolConfig;
begin
  Result := FConfig;
end;

procedure TvmRedisConnectionPool.Initialize;
begin
  if FInitialized then 
    Exit;

  FConfig.Validate;

  FLock.Enter;
  try
    EnsureMinConnections;
    FLastCleanupAt := Now;
    FInitialized := True;
    if Assigned(FLogger) then
      FLogger.LogInfo(Format('Inizializzazione pool con min=%d, max=%d connessioni', [FConfig.MinConnections, FConfig.MaxConnections]));
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisConnectionPool.Shutdown;
var
  lInUse: Integer;
begin
  FLock.Enter;
  try
    if FShutdown then
      Exit;

    FShutdown := True;

    if Assigned(FLogger) then
      FLogger.LogInfo('Shutdown pool in corso...');

    // Distrugge solo le connessioni libere. Quelle in uso appartengono al
    // thread che le sta usando, anche fuori dal lock (ResetState, PING,
    // SELECT): le distrugge ReleaseConnection quando tornano al pool (#39)
    lInUse := 0;
    for var I := FConnections.Count - 1 downto 0 do
    begin
      if FConnections[I].InUse then
      begin
        Inc(lInUse);
        Continue;
      end;

      try
        DestroyConnection(FConnections[I]);
        Inc(FStats.TotalDestroyed);
      except
        on E: Exception do
          if Assigned(FLogger) then
            FLogger.LogError('Errore durante shutdown: ' + E.Message);
      end;
    end;

    if Assigned(FLogger) then
    begin
      if lInUse > 0 then
        FLogger.LogWarning(Format('Shutdown: %d connessioni ancora in uso, verranno chiuse al rilascio', [lInUse]));

      FLogger.LogInfo('Pool shutdown completato');
      LogStats;
    end;
  finally
    FLock.Leave;
  end;
end;

function TvmRedisConnectionPool.CreateConnection: TvmPooledConnection;
begin
  Result := TvmPooledConnection.Create(Self, FRedisConfig, FLogger, FTransport);

  if Assigned(FLogger) then
    FLogger.LogDebug('Nuova connessione creata nel pool');
end;

procedure TvmRedisConnectionPool.DestroyConnection(aConnection: TvmPooledConnection);
begin
  if not Assigned(aConnection) then
    Exit;

  try
    FConnections.Remove(aConnection);

    if Assigned(FLogger) then
      FLogger.LogDebug('Connessione rimossa dal pool');
  except
    on E: Exception do
      if Assigned(FLogger) then
        FLogger.LogError('Errore rimozione connessione: ' + E.Message);
  end;
end;

function TvmRedisConnectionPool.FindIdleConnection(out aNeedsValidation: Boolean): TvmPooledConnection;
begin
  // Chiamata con FLock acquisito. Nessun I/O: la connessione trovata viene
  // riservata (InUse) e, se serve, il chiamante la valida fuori dal lock.
  Result := nil;
  aNeedsValidation := False;

  for var I := FConnections.Count - 1 downto 0 do
  begin
    var lConnection := FConnections[I];
    if lConnection.InUse then
      Continue;

    if not lConnection.IsHealthy then
    begin
      // Connessione disconnessa: va rimossa subito, così libera lo slot (#12)
      if Assigned(FLogger) then
        FLogger.LogWarning('Connessione disconnessa trovata nel pool: rimossa');
      DestroyConnection(lConnection);
      Inc(FStats.TotalDestroyed);
      Inc(FStats.TotalErrors);
      Continue;
    end;

    // Il tempo di inattività va letto prima di TryAcquire, che lo azzera
    var lIdleMs := lConnection.IdleTimeMs;
    if lConnection.TryAcquire then
    begin
      aNeedsValidation := FConfig.EnableHealthCheck and (lIdleMs > FConfig.ValidationInterval);
      Exit(lConnection);
    end;
  end;
end;

function TvmRedisConnectionPool.CanCreateNewConnection: Boolean;
begin
  Result := FConnections.Count + FPendingCreations < FConfig.MaxConnections;
end;

procedure TvmRedisConnectionPool.EnsureMinConnections;
begin
  var CurrentCount := FConnections.Count;

  if CurrentCount < FConfig.MinConnections then
  begin
    for var I := CurrentCount + 1 to FConfig.MinConnections do
    begin
      try
        var Connection := CreateConnection;
        FConnections.Add(Connection);
        Inc(FStats.TotalCreated);
      except
        on E: Exception do
        begin
          Inc(FStats.TotalErrors);
          if Assigned(FLogger) then
            FLogger.LogError('Errore creazione connessione minima: ' + E.Message);
          Break;
        end;
      end;
    end;
  end;
end;

procedure TvmRedisConnectionPool.CleanupIdleConnections;
begin
  // Chiamata con FLock acquisito. Nessun I/O (#12, #13):
  // - le connessioni disconnesse vengono sempre rimosse, anche sotto il minimo;
  // - quelle inattive oltre IdleTimeout solo finché si resta sopra MinConnections.
  var lRemovedCount := 0;

  for var I := FConnections.Count - 1 downto 0 do
  begin
    var lConnection := FConnections[I];

    if lConnection.InUse then
      Continue;

    var lIsDead := not lConnection.IsHealthy;
    var lIsIdle := (lConnection.IdleTimeMs > FConfig.IdleTimeout) and
                   (FConnections.Count > FConfig.MinConnections);

    if lIsDead or lIsIdle then
    begin
      if Assigned(FLogger) then
      begin
        if lIsDead then
          FLogger.LogDebug('Rimozione connessione disconnessa')
        else
          FLogger.LogDebug(Format('Rimozione connessione idle da %d ms', [lConnection.IdleTimeMs]));
      end;

      DestroyConnection(lConnection);
      Inc(FStats.TotalDestroyed);
      if lIsDead then
        Inc(FStats.TotalErrors);
      Inc(lRemovedCount);
    end;
  end;

  if (lRemovedCount > 0) and Assigned(FLogger) then
    FLogger.LogInfo(Format('Rimosse %d connessioni idle o disconnesse', [lRemovedCount]));
end;

procedure TvmRedisConnectionPool.CleanupIfDue;
begin
  // Chiamata con FLock acquisito: pulizia al massimo una volta ogni ValidationInterval,
  // invece che a ogni rilascio (#12, #13)
  if MilliSecondsBetween(Now, FLastCleanupAt) < FConfig.ValidationInterval then
    Exit;

  FLastCleanupAt := Now;
  CleanupIdleConnections;
end;

function TvmRedisConnectionPool.InternalAcquire(aDb: Integer): IvmRedisClient;
var
  lConnection: TvmPooledConnection;
  lNeedsValidation: Boolean;
  lMustCreate: Boolean;
begin
  if not FInitialized then
    raise EvmRedisException.Create('Pool non inizializzato. Chiamare Initialize prima.');
  if FShutdown then
    raise EvmRedisException.Create('Pool in fase di shutdown');

  var lStart := Now;
  var lTimeoutTime := IncMilliSecond(lStart, FConfig.AcquireTimeout);
  lConnection := nil;


  TInterlocked.Increment(FWaitingRequests);
  try
    while (lConnection = nil) and (Now < lTimeoutTime) do
    begin
      lNeedsValidation := False;
      lMustCreate := False;

      FLock.Enter;
      try
        // Shutdown arrivato mentre si aspettava una connessione libera (#39)
        if FShutdown then
          raise EvmRedisException.Create('Pool in fase di shutdown');

        CleanupIfDue;
        lConnection := FindIdleConnection(lNeedsValidation);

        if (lConnection = nil) and CanCreateNewConnection then
        begin
          Inc(FPendingCreations);
          lMustCreate := True;
        end;
      finally
        FLock.Leave;
      end;

      // Fuori dal lock: creazione della connessione
      if lMustCreate then
        lConnection := CreateReservedConnection;

      // PING fuori dal lock: la connessione è già riservata (InUse), quindi
      // nessun altro thread la tocca. Se fallisce la si distrugge e si riprova
      // subito con la successiva (#12).
      if (lConnection <> nil) and lNeedsValidation and (not lConnection.Validate) then
      begin
        if Assigned(FLogger) then
          FLogger.LogWarning('PING fallito su una connessione inattiva: rimossa dal pool');
        FLock.Enter;
        try
          DestroyConnection(lConnection);
          Inc(FStats.TotalDestroyed);
          Inc(FStats.TotalErrors);
        finally
          FLock.Leave;
        end;
        lConnection := nil;
        Continue;
      end;

      if lConnection = nil then
        Sleep(10);
    end;

    if lConnection = nil then
      raise EvmRedisTimeoutException.CreateFmt('Timeout acquisizione connessione dopo %d ms. Pool saturo?', [FConfig.AcquireTimeout]);

    {-------------------------------------------------------------------------------------
      Author: Muzio
      Comment:
        FIX: riposiziona la connessione sul database richiesto.
        Se lConnection.EnsureDatabase(aDb) solleva un eccezione la connessione viene distrutta
        e l'eccezione rilanciata.
    --------------------------------------------------------------------------------------}
    if aDb >= 0 then
    begin
      try
        lConnection.EnsureDatabase(aDb);
      except
        FLock.Enter;
        try
          DestroyConnection(lConnection);
          Inc(FStats.TotalErrors);
        finally
          FLock.Leave;
        end;
        raise;
      end;
    end;

    var lElapsed := MilliSecondsBetween(Now, lStart);

    FLock.Enter;
    try
      // Shutdown arrivato durante creazione, PING o SELECT: la connessione
      // è ancora nostra (InUse), la distruggiamo invece di consegnarla (#39)
      if FShutdown then
      begin
        DestroyConnection(lConnection);
        Inc(FStats.TotalDestroyed);
        raise EvmRedisException.Create('Pool in fase di shutdown');
      end;

      UpdateAcquireTime(lElapsed);
      Inc(FStats.TotalAcquired);
    finally
      FLock.Leave;
    end;

    Result := lConnection.Client;

    if Assigned(FLogger) then
      FLogger.LogDebug(Format('Connessione acquisita in %d ms (db=%d)', [lElapsed, lConnection.CurrentDb]));
  finally
    TInterlocked.Decrement(FWaitingRequests);
  end;
end;

function TvmRedisConnectionPool.AcquireConnection: IvmRedisClient;
begin
  Result := InternalAcquire(FRedisConfig.Database);
end;

function TvmRedisConnectionPool.AcquireConnectionOnDb(aDb: Integer): IvmRedisClient;
begin
  Result := InternalAcquire(aDb);
end;

procedure TvmRedisConnectionPool.ReleaseConnection(aClient: IvmRedisClient);
var
  lConn: TvmPooledConnection;
  lShutdown: Boolean;
begin
  if not Assigned(aClient) then
    Exit;

  lConn := nil;
  FLock.Enter;
  try
    lShutdown := FShutdown;

    for var lItem in FConnections do
    begin
      if lItem.Client = aClient then
      begin
        lConn := lItem;
        Inc(FStats.TotalReleased);
        Break;
      end;
    end;
  finally
    FLock.Leave;
  end;

  if lConn = nil then
  begin
    if Assigned(FLogger) then
      FLogger.LogWarning('Tentativo di rilasciare connessione non nel pool');
    Exit;
  end;

  // lConn è ancora InUse: nessun altro thread la distrugge, nemmeno Shutdown (#39),
  // quindi si può usare fuori dal lock. Durante lo shutdown verrà distrutta
  // comunque: il RESET sarebbe un round trip inutile.
  var lDirty := aClient.IsInTransaction or aClient.IsWatching or aClient.IsPipelineActive;
  var lResetFailed := (not lShutdown) and (not lDirty) and FConfig.ResetOnRelease and (not lConn.ResetState);

  FLock.Enter;
  try
    // Controllo difensivo: dopo il #39 una connessione InUse la toglie dalla
    // lista solo chi la possiede, quindi qui dovrebbe esserci sempre
    if FConnections.IndexOf(lConn) < 0 then
      Exit;

    if FShutdown then
    begin
      // Shutdown arrivato mentre la connessione era in uso: la chiude chi la rilascia
      DestroyConnection(lConn);
      Inc(FStats.TotalDestroyed);
    end
    else if lDirty then
    begin
      if Assigned(FLogger) then
        FLogger.LogWarning('Connessione rilasciata con MULTI/WATCH/pipeline aperti: viene distrutta');
      DestroyConnection(lConn);
      Inc(FStats.TotalDestroyed);
    end
    else if lResetFailed then
    begin
      if Assigned(FLogger) then
        FLogger.LogWarning('Reset fallito al rilascio: Connessione distrutta');
      DestroyConnection(lConn);
      Inc(FStats.TotalDestroyed);
      Inc(FStats.TotalErrors);
    end
    else
    begin
      lConn.Release;
      if Assigned(FLogger) then
        FLogger.LogDebug('Connessione rilasciata al pool');
    end;
    // La pulizia non si fa più a ogni rilascio ma in acquisizione, al massimo
    // una volta ogni ValidationInterval (CleanupIfDue, #12)
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisConnectionPool.UpdateAcquireTime(aTimeMs: Int64);
begin
  var TotalAcquired := FStats.TotalAcquired + 1;
  FStats.AverageAcquireTimeMs := (FStats.AverageAcquireTimeMs * (TotalAcquired - 1) + aTimeMs) / TotalAcquired;
end;

function TvmRedisConnectionPool.GetStats: TvmRedisPoolStats;
begin
  FLock.Enter;
  try
    FStats.TotalConnections := FConnections.Count;
    FStats.ActiveConnections := 0;
    FStats.IdleConnections := 0;
    FStats.WaitingRequests := FWaitingRequests;

    for var lConnection in FConnections do
    begin
      if lConnection.InUse then
        Inc(FStats.ActiveConnections)
      else
        Inc(FStats.IdleConnections);
    end;

    Result := FStats;
  finally
    FLock.Leave;
  end;
end;

procedure TvmRedisConnectionPool.LogStats;
begin
  if not Assigned(FLogger) then
    Exit;

  var lStats := GetStats;
  FLogger.LogInfo('=== Redis Connection Pool lStats ===');
  FLogger.LogInfo(lStats.ToString);
  FLogger.LogInfo('==================================');
end;

function TvmRedisConnectionPool.CreateReservedConnection: TvmPooledConnection;
var
  lShutdown: Boolean;
begin
  // Chiamata SENZA FLock: il chiamante ha già riservato uno slot con
  // Inc(FPendingCreations). Connessione TCP, AUTH, SELECT e retry avvengono
  // quindi senza bloccare gli altri thread (#13).
  try
    Result := CreateConnection;
  except
    on E: Exception do
    begin
      FLock.Enter;
      try
        Dec(FPendingCreations);
        Inc(FStats.TotalErrors);
      finally
        FLock.Leave;
      end;
      if Assigned(FLogger) then
        FLogger.LogError('Errore creazione connessione: ' + E.Message);
      raise;
    end;
  end;

  Result.MarkAsUsed;

  FLock.Enter;
  try
    Dec(FPendingCreations);
    lShutdown := FShutdown;
    if not lShutdown then
    begin
      FConnections.Add(Result);
      Inc(FStats.TotalCreated);
    end;
  finally
    FLock.Leave;
  end;

  // Shutdown arrivato mentre la connessione veniva creata: non entra nel pool
  if lShutdown then
  begin
    Result.Free;
    raise EvmRedisException.Create('Pool in fase di shutdown');
  end;

  if Assigned(FLogger) then
    FLogger.LogDebug('Creata nuova connessione on-demand');
end;

{ TvmRedisPoolHelper }

class function TvmRedisPoolHelper.Execute<T>(aPool: IvmRedisConnectionPool; aFunc: TFunc<IvmRedisClient, T>): T;
begin
  var lClient := aPool.AcquireConnection;
  try
    Result := aFunc(lClient);
  finally
    aPool.ReleaseConnection(lClient);
  end;
end;

class procedure TvmRedisPoolHelper.Execute(aPool: IvmRedisConnectionPool; aProc: TProc<IvmRedisClient>);
begin
  var lClient := aPool.AcquireConnection;
  try
    aProc(lClient);
  finally
    aPool.ReleaseConnection(lClient);
  end;
end;

{ TvmPooledRedisClient }

class operator TvmPooledRedisClient.Initialize(out Dest: TvmPooledRedisClient);
begin
  Dest.Pool := nil;
  Dest.Client := nil;
  Dest.Acquired := False;
end;

class operator TvmPooledRedisClient.Finalize(var Dest: TvmPooledRedisClient);
begin
  Dest.Release;
end;

class operator TvmPooledRedisClient.Assign(var Dest: TvmPooledRedisClient;
  const [ref] Src: TvmPooledRedisClient);
var
  lSrc: PvmPooledRedisClient;
begin
  if @Dest = @Src then
    Exit;

  // La destinazione rilascia l'eventuale connessione che possedeva già
  Dest.Release;

  // Trasferimento di proprietà: la sorgente non possiede più la connessione.
  // Anche "X := TvmPooledRedisClient.Create(...)" passa di qui: il compilatore
  // costruisce un temporaneo, lo assegna a X e poi lo finalizza.
  lSrc := @Src;
  Dest.Pool := lSrc^.Pool;
  Dest.Client := lSrc^.Client;
  Dest.Acquired := lSrc^.Acquired;
  lSrc^.Acquired := False;
  lSrc^.Client := nil;
  lSrc^.Pool := nil;
end;

constructor TvmPooledRedisClient.Create(aPool: IvmRedisConnectionPool);
begin
  Pool := aPool;
  Client := Pool.AcquireConnection;
  Acquired := True;
end;

procedure TvmPooledRedisClient.Release;
begin
  if Acquired and Assigned(Client) then
  begin
    Pool.ReleaseConnection(Client);
    Acquired := False;
    Client := nil;
  end;
end;

{ TvmRedisThreadHelper }

class procedure TvmRedisThreadHelper.WorkerThread(aPool: IvmRedisConnectionPool; aThreadNum: Integer; aIterations: Integer);
begin
  for var I := 1 to aIterations do
  begin
    TvmRedisPoolHelper.Execute(aPool,
      procedure(aClient: IvmRedisClient)
      begin
        var lKey := Format('thread:%d:counter', [aThreadNum]);
        aClient.Incr(lKey);
        Sleep(Random(100));
      end
    );
  end;
end;

end.
