/** Public data shapes used by the store, wire protocol and client. */

export interface PublishResult {
  /** Globally comparable publish order (monotonic, gap-free per data dir). */
  seq: number;
  publishedAt: number;
  /** Number of subscriptions that had this version parked as a result. */
  deliveries: number;
}

export interface SubscribeResult {
  subscription: string;
  /** Only publishes with seq > boundarySeq are ever delivered. */
  boundarySeq: number;
  created: boolean;
}

export interface LeasedMessage {
  seq: number;
  node: string;
  body: unknown;
  publishedAt: number;
  leaseToken: string;
  leaseExpiresAt: number;
  leaseMs: number;
}

export interface AckResult {
  subscription: string;
  node: string;
  ackedSeq: number;
}

export interface Stats {
  publishSeq: number;
  subscriptions: number;
  deliveryRows: number;
  /** Rows with a currently deliverable version. */
  ready: number;
  /** Rows holding the coalesced newest version behind a lease. */
  backlogged: number;
  /** Rows with an outstanding lease (expired ones still count until re-claimed). */
  leased: number;
  /** Leases whose validity window has already passed. */
  expiredLeases: number;
  /** Distinct stored body blobs (shared by all subscriptions). */
  bodies: number;
  bodyBytes: number;
  /** References from delivery rows to stored bodies. */
  bodyReferences: number;
  progressRows: number;
  dataDirBytes: number;
  leaseMs: number;
}

export interface ReclaimResult {
  bodiesDeleted: number;
  beforeBytes: number;
  afterBytes: number;
  freelistPages: number;
}

export interface ProgressEntry {
  node: string;
  ackedSeq: number;
  ackedAt: number;
}

export interface SubscriptionInfo {
  subscription: string;
  boundarySeq: number;
  createdAt: number;
  /** Nodes with a deliverable version parked (not necessarily claimable). */
  pendingNodes: number;
  /** Nodes currently blocked by an outstanding lease. */
  leasedNodes: number;
}

export interface HelloResult {
  server: 'farmbus';
  version: string;
  publishSeq: number;
  leaseMs: number;
  dataDir: string;
}
