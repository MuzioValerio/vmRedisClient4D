{-----------------------------------------------------------------------------
 Project: vmRedisClient
 Unit Name: vmRedis.Client.Intf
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
  - Updated:   2026 - Rimossa dipendenza da vmRedis.Transport.Synapse.
  - Updated:   08/11/2026 - Aggiunti IsInTransaction, IsWatching, IsPipelineActive
                      e CurrentDb, letti dal pool al rilascio della connessione (#3).
 - Updated:   12/11/2026 - v3.0: unit rinominata da Redis.* a vmRedis.* e prefisso vm
   su tutti i tipi pubblici, per convivere con delphiredisclient (punto 28)
 - Updated:   29/12/2026 - TryZScore (#17); documentato il comportamento in MULTI (#18)
-----------------------------------------------------------------------------}

unit vmRedis.Client.Intf;

interface

uses
  System.Classes, System.SysUtils, System.Generics.Collections,
  vmRedis.Types,
  vmRedis.Response,
  vmRedis.PubSub,
  vmRedis.Connection.Config;

type
  IvmRedisClient = interface
  ['{9B8C7D6E-5F4A-3B2C-1D0E-9F8A7B6C5D4E}']

    // =========================================================================
    // Connessione
    // =========================================================================
    procedure Connect;
    procedure Disconnect;
    function IsConnected: Boolean;

    // =========================================================================
    // Stato della Connessione e Database Corrente
    // =========================================================================
    function IsInTransaction: Boolean;
    function IsWatching: Boolean;
    function IsPipelineActive: Boolean;
    function CurrentDb: Integer;

    function Ping: Boolean;
    function HealthCheckDetailed: TvmRedisHealthInfo;
    procedure LogHealthStatus;

    // =========================================================================
    // Chiavi - operazioni generiche
    // =========================================================================
    function Get(const aKey: string): IvmRedisResponse;
    function SetValue(const aKey, aValue: string): Boolean;
    function SetEx(const aKey, aValue: string; aSeconds: Integer): Boolean;
    function PSetEx(const aKey, aValue: string; aMilliseconds: Int64): Boolean;
    function SetNX(const aKey, aValue: string): Boolean;
    function GetEx(const aKey: string; aSeconds: Integer): IvmRedisResponse;
    function GetExPersist(const aKey: string): IvmRedisResponse;
    function GetDel(const aKey: string): IvmRedisResponse;
    function GetSet(const aKey, aValue: string): IvmRedisResponse;

    function MGet(const aKeys: array of string): TArray<string>;
    function MSet(const aPairs: array of string): Boolean;
    function MSetNX(const aPairs: array of string): Boolean;

    function Del(const aKeys: array of string): Integer;
    function Unlink(const aKeys: array of string): Integer;
    function Exists(const aKeys: array of string): Integer;

    function Expire(const aKey: string; aSeconds: Integer): Boolean;
    function PExpire(const aKey: string; aMilliseconds: Int64): Boolean;
    function ExpireAt(const aKey: string; aUnixTimestamp: Int64): Boolean;
    function PExpireAt(const aKey: string; aUnixTimestampMs: Int64): Boolean;
    function Persist(const aKey: string): Boolean;
    function TTL(const aKey: string): Integer;
    function PTTL(const aKey: string): Int64;
    function ExpireTime(const aKey: string): Int64;
    function PExpireTime(const aKey: string): Int64;

    function KeyType(const aKey: string): string;
    function Rename(const aKey, aNewKey: string): Boolean;
    function RenameNX(const aKey, aNewKey: string): Boolean;
    function RandomKey: string;
    function Copy(const aSrcKey, aDstKey: string; aReplace: Boolean = False): Boolean;

    function Keys(const aPattern: string): TArray<string>;
    function Scan(aCursor: Int64; const aPattern: string = ''; aCount: Integer = 10): TvmRedisScanResult;

    // =========================================================================
    // Stringhe
    // =========================================================================
    function Append(const aKey, aValue: string): Integer;
    function Incr(const aKey: string): Int64;
    function IncrBy(const aKey: string; aIncrement: Int64): Int64;
    function IncrByFloat(const aKey: string; aIncrement: Double): Double;
    function Decr(const aKey: string): Int64;
    function DecrBy(const aKey: string; aDecrement: Int64): Int64;
    function StrLen(const aKey: string): Integer;
    function SetRange(const aKey: string; aOffset: Integer; const aValue: string): Integer;
    function GetRange(const aKey: string; aStart, aEnd: Integer): string;

    // =========================================================================
    // Liste
    // =========================================================================
    function LPush(const aKey: string; const aValues: array of string): Integer;
    function RPush(const aKey: string; const aValues: array of string): Integer;
    function LPushX(const aKey: string; const aValues: array of string): Integer;
    function RPushX(const aKey: string; const aValues: array of string): Integer;
    function LPop(const aKey: string): IvmRedisResponse;
    function RPop(const aKey: string): IvmRedisResponse;
    function LLen(const aKey: string): Integer;
    function LRange(const aKey: string; aStart, aStop: Integer): TArray<string>;
    function LIndex(const aKey: string; aIndex: Integer): IvmRedisResponse;
    function LSet(const aKey: string; aIndex: Integer; const aValue: string): Boolean;
    function LInsert(const aKey: string; aBefore: Boolean; const aPivot, aValue: string): Integer;
    function LRem(const aKey: string; aCount: Integer; const aValue: string): Integer;
    function LTrim(const aKey: string; aStart, aStop: Integer): Boolean;
    function LMove(const aSrc, aDst: string; aSrcLeft, aDstLeft: Boolean): IvmRedisResponse;

    // =========================================================================
    // Set
    // =========================================================================
    function SAdd(const aKey: string; const aMembers: array of string): Integer;
    function SRem(const aKey: string; const aMembers: array of string): Integer;
    function SMembers(const aKey: string): TArray<string>;
    function SIsMember(const aKey, aMember: string): Boolean;
    function SMIsMember(const aKey: string; const aMembers: array of string): TArray<Boolean>;
    function SCard(const aKey: string): Integer;
    function SPop(const aKey: string; aCount: Integer = 1): TArray<string>;
    function SRandMember(const aKey: string; aCount: Integer = 1): TArray<string>;
    function SMove(const aSrc, aDst, aMember: string): Boolean;
    function SUnion(const aKeys: array of string): TArray<string>;
    function SUnionStore(const aDst: string; const aKeys: array of string): Integer;
    function SInter(const aKeys: array of string): TArray<string>;
    function SInterStore(const aDst: string; const aKeys: array of string): Integer;
    function SDiff(const aKeys: array of string): TArray<string>;
    function SDiffStore(const aDst: string; const aKeys: array of string): Integer;
    function SScan(const aKey: string; aCursor: Int64; const aPattern: string = ''; aCount: Integer = 10): TvmRedisScanResult;

    // =========================================================================
    // Hash
    // =========================================================================
    function HSet(const aKey, aField, aValue: string): Boolean;
    function HGet(const aKey, aField: string): IvmRedisResponse;
    function HGetAll(const aKey: string): TArray<string>;
    function HMGet(const aKey: string; const aFields: array of string): TArray<string>;
    function HMSet(const aKey: string; const aPairs: array of string): Boolean;
    function HDel(const aKey: string; const aFields: array of string): Integer;
    function HExists(const aKey, aField: string): Boolean;
    function HKeys(const aKey: string): TArray<string>;
    function HVals(const aKey: string): TArray<string>;
    function HLen(const aKey: string): Integer;
    function HIncrBy(const aKey, aField: string; aIncrement: Int64): Int64;
    function HIncrByFloat(const aKey, aField: string; aIncrement: Double): Double;
    function HRandField(const aKey: string; aCount: Integer = 1): TArray<string>;
    function HScan(const aKey: string; aCursor: Int64; const aPattern: string = ''; aCount: Integer = 10): TvmRedisScanResult;

    // =========================================================================
    // Sorted Set
    // =========================================================================
    function ZAdd(const aKey: string; aScore: Double; const aMember: string): Boolean;
    function ZAddOpt(const aKey: string; aScore: Double; const aMember: string; aOption: TvmRedisZAddOption; aCH: Boolean = False): Integer;
    function ZRem(const aKey: string; const aMembers: array of string): Integer;
    // 0.0 se il membro non esiste: per distinguerlo da uno score 0 usare TryZScore
    function ZScore(const aKey, aMember: string): Double;
    function TryZScore(const aKey, aMember: string; out aScore: Double): Boolean;
    function ZIncrBy(const aKey: string; aIncrement: Double; const aMember: string): Double;
    function ZCard(const aKey: string): Integer;
    function ZCount(const aKey, aMin, aMax: string): Integer;
    function ZRank(const aKey, aMember: string): Integer;
    function ZRevRank(const aKey, aMember: string): Integer;
    function ZRange(const aKey: string; aStart, aStop: Integer; aWithScores: Boolean = False): TArray<string>;
    function ZRevRange(const aKey: string; aStart, aStop: Integer; aWithScores: Boolean = False): TArray<string>;
    function ZRangeByScore(const aKey, aMin, aMax: string; aWithScores: Boolean = False; aOffset: Integer = 0; aCount: Integer = -1): TArray<string>;
    function ZRevRangeByScore(const aKey, aMax, aMin: string; aWithScores: Boolean = False; aOffset: Integer = 0; aCount: Integer = -1): TArray<string>;
    function ZPopMin(const aKey: string; aCount: Integer = 1): TArray<string>;
    function ZPopMax(const aKey: string; aCount: Integer = 1): TArray<string>;
    function ZRandMember(const aKey: string; aCount: Integer = 1): TArray<string>;
    function ZScan(const aKey: string; aCursor: Int64; const aPattern: string = ''; aCount: Integer = 10): TvmRedisScanResult;

    // =========================================================================
    // HyperLogLog
    // =========================================================================
    function PFAdd(const aKey: string; const aElements: array of string): Boolean;
    function PFCount(const aKeys: array of string): Int64;
    function PFMerge(const aDstKey: string; const aSrcKeys: array of string): Boolean;

    // =========================================================================
    // Transazioni
    // =========================================================================
    procedure Watch(const aKeys: array of string);
    procedure Unwatch;
    // Dopo Multi i comandi vengono solo accodati e i risultati arrivano da Exec.
    // I metodi che restituiscono un tipo Delphi danno un valore neutro (False, 0,
    // '' o array vuoto; -1 per ZRank e ZRevRank), quelli che restituiscono
    // IvmRedisResponse danno la risposta QUEUED
    procedure Multi;
    function  Exec: IvmRedisResponse;
    procedure Discard;

    // =========================================================================
    // Pipeline
    // =========================================================================
    procedure BeginPipeline;
    procedure PipelineCommand(const aParts: array of string);
    function  ExecPipeline: TArray<IvmRedisResponse>;

    // =========================================================================
    // Scripting Lua
    // =========================================================================
    function Eval(const aScript: string; const aKeys: array of string; const aArgs: array of string): IvmRedisResponse;
    function EvalSha(const aSha: string; const aKeys: array of string; const aArgs: array of string): IvmRedisResponse;
    function ScriptLoad(const aScript: string): string;

    // =========================================================================
    // Server / Admin
    // =========================================================================
    function  DbSize: Int64;
    function  FlushDb(aAsync: Boolean = False): Boolean;
    function  Info(const aSection: string = ''): string;
    function  Select(aDb: Integer): Boolean;
    function  ClientSetName(const aName: string): Boolean;
    function  ClientGetName: string;
    function  ConfigGet(const aParameter: string): TArray<string>;
    function  ConfigSet(const aName, aValue: string): Boolean;

    // =========================================================================
    // Pub/Sub
    // =========================================================================
    function CreatePublisher: IvmRedisPubSubPublisher;
    function CreateSubscriber: IvmRedisPubSubClient;
    function Publish(const aChannel, aMessage: string): Integer;

    // =========================================================================
    // Comando generico
    // =========================================================================
    function ExecuteCommand(const aParts: array of string): IvmRedisResponse;
  end;

implementation

end.
