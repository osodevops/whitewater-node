export {
  FeedClient,
  ReaderSessionClient,
  StateStore,
  StateStoresClient,
  Subscription,
  SubscriptionMemberClient,
  PredictiveAutoTuner,
  VirtualClock,
  WhitewaterClient,
  WriterSessionClient,
  DEFAULT_MAX_PAGE_SIZE,
} from "./clients.js";
export type { AppendInput, WhitewaterClientOptions } from "./clients.js";
export { codecs, textMetadata } from "./codecs.js";
export type { Codec, SimpleKeyCodec, SimpleStoreKey } from "./codecs.js";
export { Feed, FeedReader, FeedWriter } from "./feed.js";
export { Domain, ReaderBuilder, scoped, SubscriptionRef, WriterBuilder } from "./domain.js";
export type { FeedSchema, SchemaDecl, Scoped, ScopedRef } from "./domain.js";
export { FeedConsumer } from "./consumer.js";
export type {
  FeedEvent,
  FeedMessage,
  FeedPage,
  FeedReaderPage,
  WriteCallback,
} from "./feed.js";
export {
  AbstractStoreKeySet,
  GenericStoreKeySet,
  Store,
  StoreKeySet,
} from "./store-view.js";
export type { NamedKeysInput, Row, RowPage, RowsResult } from "./store-view.js";
export {
  decodePipes,
  demandCounter,
  indexBound,
  indexPredicate,
  Pipe,
  PipeOperation,
  Time,
  WindowAggregation,
} from "./operations.js";
export type {
  DemandReport,
  DemandRow,
  EnrichFreshness,
  EnrichMiss,
  EnrichPipeOptions,
  HotKey,
  IndexBound,
  IndexPage,
  IndexPredicate,
  IndexRow,
  PipeInfo,
  WindowPipeOptions,
  WindowTime,
} from "./operations.js";
export {
  AmbiguousResult,
  Conflict,
  LeaseConflict,
  Refused,
  SchemaValidation,
  StaleSession,
  Unavailable,
  WhitewaterError,
} from "./errors.js";
export {
  SCHEMA_STORE_DOMAIN,
  SCHEMA_STORE_NAME,
  SchemaCompatibility,
  SchemaRegistry,
  SchemaTarget,
  SchemaType,
} from "./schema-registry.js";
export type {
  SchemaCompatibilityResult,
  SchemaEntry,
  SchemaVersion,
} from "./schema-registry.js";
export { createFakeRiverbed, FakeRiverbed } from "./testing.js";
export type { FakeRiverbedOptions } from "./testing.js";
export { Cursor, Extractor, MAX_NAMED_KEYS, ReaderStart } from "./models.js";
export type {
  AppendBatchResult,
  AppendResult,
  ControlExecution,
  FeedAppend,
  FeedRecord,
  Joined,
  MemberPage,
  MutationResult,
  NamedKey,
  ReaderPage,
  ReaderSession,
  ServerFeedback,
  StatementResult,
  StoreExtractor,
  StoreFreshness,
  StorePage,
  StoreRow,
  StoreRows,
  StoreValue,
  TemporaryFetchOptions,
  TemporaryFetchPage,
  WorkLease,
} from "./models.js";

export {
  type HistoryPolicySpec,
  setHistoryPolicyOnDomain,
  setHistoryPolicyOnFeed,
  clearHistoryPolicyOnDomain,
  clearHistoryPolicyOnFeed,
  setLegalHold,
  dropLegalHold,
  eraseFeed,
  showHistoryPolicies,
  showLegalHolds,
} from "./operations.js";
