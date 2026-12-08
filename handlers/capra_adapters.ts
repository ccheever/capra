import {
  CacheStatus,
  EntityCompanionProvider,
  EntityDatabaseAdapter,
  EntityQueryContextProvider,
  NoOpEntityMetricsAdapter,
  getDatabaseFieldForEntityField,
  type CacheLoadResult,
  type EntityConfiguration,
  type FieldTransformerMap,
  type IEntityCacheAdapter,
  type IEntityCacheAdapterProvider,
  type IEntityDatabaseAdapterProvider,
  type IEntityLoadKey,
  type IEntityLoadValue,
  type TransactionConfig,
} from "@expo/entity";

export interface RolloutEvaluation {
  decision: string;
  bucket: number;
}

export interface CacheLoadItem {
  status: "hit" | "miss" | "negative";
  item?: Record<string, unknown>;
}

/**
 * Per-request capabilities minted by Rust `src/vm_pool.rs` onto `ctx` (zero ambient authority).
 */
export interface CapraHostCapabilities {
  sqlFetchManyWhere(
    table: string,
    columns: readonly string[],
    tuples: readonly (readonly unknown[])[],
  ): Promise<Record<string, unknown>[]>;
  sqlInsert(
    table: string,
    row: Record<string, unknown>,
  ): Promise<Record<string, unknown>[]>;
  sqlUpdate(
    table: string,
    idCol: string,
    idVal: unknown,
    patch: Record<string, unknown>,
  ): Promise<number>;
  sqlDelete(table: string, idCol: string, idVal: unknown): Promise<number>;
  cacheLoadMany(keys: readonly string[]): CacheLoadItem[];
  cacheSetMany(entries: readonly [string, Record<string, unknown> | null][]): void;
  cacheInvalidateMany(keys: readonly string[]): void;
  evaluateRollout(
    deviceId: string,
    runtimeVersion: string,
    targetRuntime: string,
    rolloutPct: number,
  ): RolloutEvaluation;
}

const SQLITE_FIELD_TRANSFORMERS: FieldTransformerMap = new Map([
  [
    "BooleanField",
    {
      read: (v: unknown) => (v === null || v === undefined ? null : Boolean(v)),
      write: (v: boolean | null) => (v === null || v === undefined ? null : v ? 1 : 0),
    },
  ],
]);

class CapraSqliteDatabaseAdapter<
  TFields extends Record<string, any>,
  TIDField extends keyof TFields,
> extends EntityDatabaseAdapter<TFields, TIDField> {
  constructor(
    entityConfiguration: EntityConfiguration<TFields, TIDField>,
    private readonly host: CapraHostCapabilities,
  ) {
    super(entityConfiguration);
  }

  protected getFieldTransformerMap(): FieldTransformerMap {
    return SQLITE_FIELD_TRANSFORMERS;
  }

  protected async fetchManyWhereInternalAsync(
    _queryInterface: unknown,
    tableName: string,
    tableColumns: readonly string[],
    tableTuples: (readonly unknown[])[],
  ): Promise<object[]> {
    return await this.host.sqlFetchManyWhere(tableName, tableColumns, tableTuples);
  }

  protected async fetchOneWhereInternalAsync(
    _queryInterface: unknown,
    tableName: string,
    tableColumns: readonly string[],
    tableTuple: readonly unknown[],
  ): Promise<object | null> {
    const rows = await this.host.sqlFetchManyWhere(tableName, tableColumns, [tableTuple]);
    return rows[0] ?? null;
  }

  protected async insertInternalAsync(
    _queryInterface: unknown,
    tableName: string,
    object: object,
  ): Promise<object[]> {
    const cfg = this.entityConfiguration;
    const idCol = getDatabaseFieldForEntityField(cfg, cfg.idField);
    const row: Record<string, unknown> = { ...(object as Record<string, unknown>) };
    if (row[idCol] === undefined || row[idCol] === null) {
      row[idCol] = globalThis.crypto.randomUUID();
    }
    return await this.host.sqlInsert(tableName, row);
  }

  protected async updateInternalAsync(
    _queryInterface: unknown,
    tableName: string,
    tableIdField: string,
    id: unknown,
    object: object,
  ): Promise<{ updatedRowCount: number }> {
    const updatedRowCount = await this.host.sqlUpdate(
      tableName,
      tableIdField,
      id,
      object as Record<string, unknown>,
    );
    return { updatedRowCount };
  }

  protected async deleteInternalAsync(
    _queryInterface: unknown,
    tableName: string,
    tableIdField: string,
    id: unknown,
  ): Promise<number> {
    return await this.host.sqlDelete(tableName, tableIdField, id);
  }
}

class CapraSqliteDatabaseAdapterProvider implements IEntityDatabaseAdapterProvider {
  constructor(private readonly host: CapraHostCapabilities) {}

  getDatabaseAdapter<TFields extends Record<string, any>, TIDField extends keyof TFields>(
    entityConfiguration: EntityConfiguration<TFields, TIDField>,
  ): EntityDatabaseAdapter<TFields, TIDField> {
    return new CapraSqliteDatabaseAdapter(entityConfiguration, this.host);
  }
}

class CapraSqliteQueryContextProvider extends EntityQueryContextProvider {
  protected getQueryInterface(): unknown {
    return {};
  }

  protected createTransactionRunner<T>(
    _transactionConfig?: TransactionConfig,
  ): (transactionScope: (queryInterface: unknown) => Promise<T>) => Promise<T> {
    return (transactionScope) => Promise.resolve(transactionScope({}));
  }

  protected createNestedTransactionRunner<T>(
    _outerQueryInterface: unknown,
  ): (transactionScope: (queryInterface: unknown) => Promise<T>) => Promise<T> {
    return (transactionScope) => Promise.resolve(transactionScope({}));
  }
}

class CapraCacheAdapter<
  TFields extends Record<string, any>,
  TIDField extends keyof TFields,
> implements IEntityCacheAdapter<TFields, TIDField>
{
  constructor(
    private readonly entityConfiguration: EntityConfiguration<TFields, TIDField>,
    private readonly host: CapraHostCapabilities,
  ) {}

  private makeKey<
    TLoadKey extends IEntityLoadKey<TFields, TIDField, TSerializedLoadValue, TLoadValue>,
    TSerializedLoadValue,
    TLoadValue extends IEntityLoadValue<TSerializedLoadValue>,
  >(key: TLoadKey, value: TLoadValue): string {
    const parts = key.createCacheKeyPartsForLoadValue(this.entityConfiguration, value);
    return `${this.entityConfiguration.tableName}:${key.getLoadMethodType()}:${parts.join(":")}`;
  }

  async loadManyAsync<
    TLoadKey extends IEntityLoadKey<TFields, TIDField, TSerializedLoadValue, TLoadValue>,
    TSerializedLoadValue,
    TLoadValue extends IEntityLoadValue<TSerializedLoadValue>,
  >(
    key: TLoadKey,
    values: readonly TLoadValue[],
  ): Promise<ReadonlyMap<TLoadValue, CacheLoadResult<TFields>>> {
    const keys = values.map((v) => this.makeKey(key, v));
    const hits = this.host.cacheLoadMany(keys);
    const out = key.vendNewLoadValueMap<CacheLoadResult<TFields>>();
    for (let i = 0; i < values.length; i++) {
      const entry = hits[i];
      if (entry && entry.status === "hit" && entry.item !== undefined) {
        out.set(values[i], {
          status: CacheStatus.HIT,
          item: entry.item as Readonly<TFields>,
        });
      } else if (entry && entry.status === "negative") {
        out.set(values[i], { status: CacheStatus.NEGATIVE });
      } else {
        out.set(values[i], { status: CacheStatus.MISS });
      }
    }
    return out;
  }

  async cacheManyAsync<
    TLoadKey extends IEntityLoadKey<TFields, TIDField, TSerializedLoadValue, TLoadValue>,
    TSerializedLoadValue,
    TLoadValue extends IEntityLoadValue<TSerializedLoadValue>,
  >(key: TLoadKey, objectMap: ReadonlyMap<TLoadValue, Readonly<TFields>>): Promise<void> {
    const entries: [string, Record<string, unknown> | null][] = [];
    for (const [val, fields] of objectMap.entries()) {
      entries.push([this.makeKey(key, val), fields as Record<string, unknown>]);
    }
    if (entries.length > 0) {
      this.host.cacheSetMany(entries);
    }
  }

  async cacheDBMissesAsync<
    TLoadKey extends IEntityLoadKey<TFields, TIDField, TSerializedLoadValue, TLoadValue>,
    TSerializedLoadValue,
    TLoadValue extends IEntityLoadValue<TSerializedLoadValue>,
  >(key: TLoadKey, values: readonly TLoadValue[]): Promise<void> {
    const entries: [string, Record<string, unknown> | null][] = values.map((v) => [
      this.makeKey(key, v),
      null,
    ]);
    if (entries.length > 0) {
      this.host.cacheSetMany(entries);
    }
  }

  async invalidateManyAsync<
    TLoadKey extends IEntityLoadKey<TFields, TIDField, TSerializedLoadValue, TLoadValue>,
    TSerializedLoadValue,
    TLoadValue extends IEntityLoadValue<TSerializedLoadValue>,
  >(key: TLoadKey, values: readonly TLoadValue[]): Promise<void> {
    const keys = values.map((v) => this.makeKey(key, v));
    if (keys.length > 0) {
      this.host.cacheInvalidateMany(keys);
    }
  }
}

class CapraCacheAdapterProvider implements IEntityCacheAdapterProvider {
  constructor(private readonly host: CapraHostCapabilities) {}

  getCacheAdapter<TFields extends Record<string, any>, TIDField extends keyof TFields>(
    entityConfiguration: EntityConfiguration<TFields, TIDField>,
  ): IEntityCacheAdapter<TFields, TIDField> {
    return new CapraCacheAdapter(entityConfiguration, this.host);
  }
}

const SHARED_METRICS = new NoOpEntityMetricsAdapter();
const SHARED_QUERY_CONTEXT_PROVIDER = new CapraSqliteQueryContextProvider();

let cachedHost: CapraHostCapabilities | null = null;
let cachedDbFlavors: ReadonlyMap<
  string,
  { adapterProvider: IEntityDatabaseAdapterProvider; queryContextProvider: EntityQueryContextProvider }
> | null = null;
let cachedCacheFlavors: ReadonlyMap<
  string,
  { cacheAdapterProvider: IEntityCacheAdapterProvider }
> | null = null;

/**
 * Create a per-request `EntityCompanionProvider` (required by `@expo/entity` so DataLoader
 * memoization stays strictly request-scoped) while reusing the stateless adapter providers
 * and flavor maps across requests on the same warm worker.
 */
export function createCompanionProvider(host: CapraHostCapabilities): EntityCompanionProvider {
  if (cachedHost !== host || cachedDbFlavors === null || cachedCacheFlavors === null) {
    cachedHost = host;
    cachedDbFlavors = new Map([
      [
        "sqlite",
        {
          adapterProvider: new CapraSqliteDatabaseAdapterProvider(host),
          queryContextProvider: SHARED_QUERY_CONTEXT_PROVIDER,
        },
      ],
    ]);
    cachedCacheFlavors = new Map([
      [
        "capra-cache",
        {
          cacheAdapterProvider: new CapraCacheAdapterProvider(host),
        },
      ],
    ]);
  }
  return new EntityCompanionProvider(SHARED_METRICS, cachedDbFlavors, cachedCacheFlavors);
}
