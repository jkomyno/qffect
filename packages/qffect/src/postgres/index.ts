import * as Pg from '@effect/sql-pg/PgClient'
import { Effect, Layer, Redacted } from 'effect'
import { QffectStorage } from '../storage'
import { migrate } from './migrations'
import { makeStorage } from './storage'

const migratedStorage = migrate().pipe(Effect.flatMap(() => makeStorage()))

export interface QffectPostgresConfig extends Pg.PgPoolConfig {}

export const QffectStoragePostgres = {
  migrate,
  layer: Layer.effect(QffectStorage, makeStorage()),
  layerWithMigrations: Layer.effect(QffectStorage, migratedStorage),
  layerConfig: (config: QffectPostgresConfig) =>
    Layer.effect(QffectStorage, migratedStorage).pipe(Layer.provide(Pg.layer(config))),
  layerUrl: (url: string) =>
    Layer.effect(QffectStorage, migratedStorage).pipe(Layer.provide(Pg.layer({ url: Redacted.make(url) }))),
} as const
