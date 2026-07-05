import { Schema, SchemaGetter } from 'effect'

/** Raised when the input passed to `enqueue` fails Schema validation. `issues` lists every field-level issue. */
export class EnqueueInputError extends Schema.TaggedErrorClass<EnqueueInputError>()('EnqueueInputError', {
  jobName: Schema.String,
  issues: Schema.Array(Schema.String),
}) {
  override get message(): string {
    return `Invalid input for job ${this.jobName}: ${this.issues.join('; ')}`
  }
}

/** Raised when `enqueue` is called with a job name that has no registered definition. */
export class UnknownJobError extends Schema.TaggedErrorClass<UnknownJobError>()('UnknownJobError', {
  jobName: Schema.String,
}) {
  override get message(): string {
    return `Unknown job ${this.jobName}`
  }
}

/** Raised when the worker polls a queue name that has no registered definition. */
export class UnknownQueueError extends Schema.TaggedErrorClass<UnknownQueueError>()('UnknownQueueError', {
  queueName: Schema.String,
}) {
  override get message(): string {
    return `Unknown queue ${this.queueName}`
  }
}

/** Raised when name-addressed operator calls target a queue with no storage trace. */
export class UnknownQueueNameError extends Schema.TaggedErrorClass<UnknownQueueNameError>()('UnknownQueueNameError', {
  queueName: Schema.String,
}) {
  override get message(): string {
    return `Unknown queue name ${this.queueName}`
  }
}

/**
 * Raised when a handler exceeds its declared execution timeout (ADR-0025).
 * Not a `QffectWorkerError`: it never reaches the worker stream's error
 * channel. It is an *expected* job failure — the worker interrupts the handler,
 * awaits its exit, and settles the attempt with this error, which retries under
 * the record's policy snapshot and is terminal only on exhaustion. It travels
 * inside `JobFailure` (and is matchable by `_tag` after the JSON round-trip),
 * never failing the stream. `timeoutMillis` is the exceeded budget.
 */
export class JobTimeoutError extends Schema.TaggedErrorClass<JobTimeoutError>()('JobTimeoutError', {
  jobName: Schema.String,
  timeoutMillis: Schema.Number,
}) {
  override get message(): string {
    return `Job ${this.jobName} exceeded its execution timeout of ${this.timeoutMillis}ms`
  }
}

/** Raised when a storage adapter operation fails. `operation` names the method that failed (e.g. `"enqueue"`, `"claim"`). */
export class QffectStorageError extends Schema.TaggedErrorClass<QffectStorageError>()('QffectStorageError', {
  cause: Schema.optionalKey(Schema.Defect()).pipe(
    Schema.encodeTo(Schema.optionalKey(Schema.Defect()), {
      // Decoding widens encoded defect JSON back to the runtime `unknown` cause type.
      decode: SchemaGetter.passthroughSupertype<Schema.Json, unknown>(),
      encode: SchemaGetter.omit(),
    }),
  ),
  message: Schema.String,
  operation: Schema.String,
}) {}

/**
 * Raised when `Qffect.layer` is built with an invalid queue or job
 * definition, when producer/control calls pass a same-name definition object
 * that is not the registered contract, or when a worker starts with a handler
 * list that does not line up with the registered contracts (a handler for an
 * unregistered job, a duplicate handler, or a registered job on a selected
 * queue with no handler).
 */
export class InvalidDefinitionError extends Schema.TaggedErrorClass<InvalidDefinitionError>()(
  'InvalidDefinitionError',
  {
    subject: Schema.String,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid ${this.subject}: ${this.reason}`
  }
}

/** Raised when `enqueue` is called with invalid options (e.g. a malformed or negative `delay`). */
export class InvalidEnqueueOptionsError extends Schema.TaggedErrorClass<InvalidEnqueueOptionsError>()(
  'InvalidEnqueueOptionsError',
  {
    subject: Schema.String,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid enqueue ${this.subject}: ${this.reason}`
  }
}

/** Raised when queue inspection is called with invalid options. */
export class InvalidInspectionOptionsError extends Schema.TaggedErrorClass<InvalidInspectionOptionsError>()(
  'InvalidInspectionOptionsError',
  {
    subject: Schema.String,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid inspection ${this.subject}: ${this.reason}`
  }
}

/** Raised when worker runtime configuration would violate durable queue invariants. */
export class InvalidWorkerOptionsError extends Schema.TaggedErrorClass<InvalidWorkerOptionsError>()(
  'InvalidWorkerOptionsError',
  {
    subject: Schema.String,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid worker ${this.subject}: ${this.reason}`
  }
}

/** Raised when qffect runtime policy configuration violates shared runtime invariants. */
export class InvalidRuntimePolicyError extends Schema.TaggedErrorClass<InvalidRuntimePolicyError>()(
  'InvalidRuntimePolicyError',
  {
    subject: Schema.String,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return `Invalid runtime policy ${this.subject}: ${this.reason}`
  }
}

/** Union of all typed errors that can surface from `Qffect.enqueue` / `Qffect.enqueueAll`. */
export type QffectEnqueueError =
  | EnqueueInputError
  | InvalidDefinitionError
  | InvalidEnqueueOptionsError
  | QffectStorageError
  | UnknownJobError

/** Union of all typed errors that can surface from queue inspection streams. */
export type QffectInspectionError = InvalidInspectionOptionsError | QffectStorageError

/** Union of all typed errors that can surface from `Qffect.pauseQueue` / `Qffect.resumeQueue`. */
export type QffectQueueControlError = InvalidDefinitionError | QffectStorageError | UnknownQueueError

/** Union of all typed errors that can surface from name-addressed operator controls. */
export type QffectQueueOperationError = QffectStorageError | UnknownQueueNameError

/** Union of all typed errors that can surface from the job worker. */
export type QffectWorkerError =
  | InvalidDefinitionError
  | InvalidWorkerOptionsError
  | QffectStorageError
  | UnknownQueueError
