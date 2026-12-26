import {
  collection,
  doc,
  FieldValue,
  getDocs,
  getDocsFromServer,
  limit,
  orderBy,
  query,
  runTransaction,
  serverTimestamp,
  startAfter,
  where,
  writeBatch,
  type DocumentReference,
  type QueryConstraint,
  type QueryDocumentSnapshot,
  type WriteBatch,
} from 'firebase/firestore';
import { db, handleFirestoreError, OperationType } from '../firebase';
import type { AdminReservation, PaymentStatus, ReservationStatus } from '../data/adminMockData';

export type ReservationSyncErrorCode =
  | 'offline'
  | 'timeout'
  | 'conflict'
  | 'permission'
  | 'not_found'
  | 'unknown';

export class ReservationSyncError extends Error {
  code: ReservationSyncErrorCode;
  constructor(code: ReservationSyncErrorCode, message?: string) {
    super(message ?? code);
    this.name = 'ReservationSyncError';
    this.code = code;
  }
}

export interface ReservationMutationResult {
  ok: boolean;
  errorCode?: ReservationSyncErrorCode;
  errorAr?: string;
  errorEn?: string;
  concurrentConflictAptNumbers?: number[];
}

const WRITE_COMMIT_TIMEOUT_MS = 15_000;

export function assertOnlineForWrite(): void {
  if (typeof navigator !== 'undefined' && navigator.onLine === false) {
    throw new ReservationSyncError('offline', 'OFFLINE: no internet connection');
  }
}

export async function runWithWriteTimeout<T>(promise: Promise<T>, timeoutMs = WRITE_COMMIT_TIMEOUT_MS): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new ReservationSyncError('timeout', 'TIMEOUT: firestore did not confirm in time'));
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function commitWithTimeout(batch: WriteBatch, timeoutMs = WRITE_COMMIT_TIMEOUT_MS): Promise<void> {
  return runWithWriteTimeout(batch.commit(), timeoutMs);
}

/** Map any thrown Firestore/network error into a clear Arabic/English result for staff UI. */
export function toReservationMutationError(
  error: unknown,
  action: 'status' | 'payment' | 'save' | 'delete'
): ReservationMutationResult {
  const actionAr =
    action === 'delete'
      ? 'حذف الحجز'
      : action === 'status'
        ? 'تغيير حالة الحجز'
        : action === 'payment'
          ? 'تغيير حالة الدفع'
          : 'حفظ الحجز';
  const actionEn =
    action === 'delete'
      ? 'delete booking'
      : action === 'status'
        ? 'update booking status'
        : action === 'payment'
          ? 'update payment status'
          : 'save booking';

  if (error instanceof BookingConflictError) {
    const listAr = error.aptNumbers.join('، ');
    const listEn = error.aptNumbers.join(', ');
    return {
      ok: false,
      errorCode: 'conflict',
      errorAr: `لم تُحفظ العملية: يوجد تعارض في التواريخ على الشقة (${listAr}). يرجى اختيار شقة أو تواريخ أخرى.`,
      errorEn: `Not saved: date conflict detected on apartment (${listEn}). Choose another unit or dates.`,
    };
  }

  if (error instanceof ReservationSyncError) {
    if (error.code === 'offline') {
      return {
        ok: false,
        errorCode: 'offline',
        errorAr: `لم يتم ${actionAr}: لا يوجد اتصال بالإنترنت حالياً. أُعيدت الواجهة للحالة السابقة.`,
        errorEn: `Failed to ${actionEn}: no internet connection. Previous state restored.`,
      };
    }
    if (error.code === 'timeout') {
      return {
        ok: false,
        errorCode: 'timeout',
        errorAr: `لم يتم تأكيد ${actionAr} من قاعدة البيانات في الوقت المحدد. تحقّق من الاتصال وأعد المحاولة؛ أُعيدت الواجهة للحالة السابقة.`,
        errorEn: `Timed out waiting for Firestore to confirm ${actionEn}. Previous state restored—please check your connection and retry.`,
      };
    }
  }

  const rawMsg = error instanceof Error ? error.message : String(error ?? '');
  let innerMsg = rawMsg;
  try {
    const parsed = JSON.parse(rawMsg) as { error?: unknown };
    if (typeof parsed?.error === 'string') innerMsg = parsed.error;
  } catch {
    // Plain error message
  }
  const lower = innerMsg.toLowerCase();

  if (
    lower.includes('offline') ||
    lower.includes('unavailable') ||
    lower.includes('network') ||
    lower.includes('failed to fetch')
  ) {
    return {
      ok: false,
      errorCode: 'offline',
      errorAr: `لم يتم ${actionAr}: تعذّر الاتصال بـ Firestore. تحقّق من الإنترنت وأعد المحاولة؛ أُعيدت الواجهة للحالة السابقة.`,
      errorEn: `Failed to ${actionEn}: could not reach Firestore. Check your connection and retry; previous state restored.`,
    };
  }

  if (lower.includes('permission') || lower.includes('insufficient')) {
    return {
      ok: false,
      errorCode: 'permission',
      errorAr: `لم يتم ${actionAr}: رفضت قاعدة البيانات العملية (صلاحيات أو بيانات غير مطابقة للقواعد مثل رقم الهوية). أُعيدت الواجهة للحالة السابقة.`,
      errorEn: `Failed to ${actionEn}: rejected by Firestore rules (check permissions or required fields such as ID number). Previous state restored.`,
    };
  }

  if (lower.includes('not-found') || lower.includes('not found') || lower.includes('no document to update')) {
    return {
      ok: false,
      errorCode: 'not_found',
      errorAr: `لم يتم ${actionAr}: السجل غير موجود في قاعدة البيانات (الحجز أو سجل التوفر). أُعيدت الواجهة للحالة السابقة.`,
      errorEn: `Failed to ${actionEn}: record not found in Firestore (reservation or availability doc). Previous state restored.`,
    };
  }

  return {
    ok: false,
    errorCode: 'unknown',
    errorAr: `لم يتم ${actionAr}: تعذّر تأكيد الحفظ في Firestore. أُعيدت الواجهة للحالة السابقة، يرجى المحاولة مجدداً.`,
    errorEn: `Failed to ${actionEn}: Firestore did not confirm the change. Previous state restored—please try again.`,
  };
}

export type OfferRedemptionErrorCode =
  | 'OFFER_NOT_FOUND'
  | 'OFFER_INACTIVE'
  | 'OFFER_DISABLED_CHECKOUT'
  | 'OFFER_EXHAUSTED'
  | 'OFFER_NOT_STARTED'
  | 'OFFER_EXPIRED'
  | 'OFFER_MIN_NIGHTS'
  | 'OFFER_SCOPE_MISMATCH';

export class OfferRedemptionError extends Error {
  code: OfferRedemptionErrorCode;
  constructor(code: OfferRedemptionErrorCode, message?: string) {
    super(message ?? code);
    this.name = 'OfferRedemptionError';
    this.code = code;
  }
}

export class BookingConflictError extends Error {
  aptNumbers: number[];
  blocks: AvailabilityBlockDoc[];
  constructor(aptNumbers: number[], blocks: AvailabilityBlockDoc[]) {
    super(`BOOKING_CONFLICT:${aptNumbers.join(',')}`);
    this.name = 'BookingConflictError';
    this.aptNumbers = aptNumbers;
    this.blocks = blocks;
  }
}

export interface CreateAtomicBookingResult {
  concurrentConflictAptNumbers: number[];
}

export interface AtomicOfferRedemptionOptions {
  offerId: string;
  code?: string;
  title?: string;
  discountAmount: number;
  apartments: { id: string; category: string }[];
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== 'object') return false;
  if (value instanceof FieldValue) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/** Strip undefined values recursively from plain objects/arrays while preserving Firestore FieldValue/Timestamp sentinels. */
export function stripUndefined<T>(input: T): T {
  if (Array.isArray(input)) {
    return input.map((item) => stripUndefined(item)) as unknown as T;
  }
  if (isPlainObject(input)) {
    const out: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(input)) {
      if (value !== undefined) {
        out[key] = stripUndefined(value);
      }
    }
    return out as T;
  }
  return input;
}

export function sanitizeFirestoreId(raw: string, fallback = 'item'): string {
  const clean = raw
    .trim()
    .replace(/[^a-zA-Z0-9_-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-|-$/g, '')
    .slice(0, 120);
  return clean || fallback;
}

export interface AvailabilityBlockDoc {
  ref: string;
  aptNumber: number;
  aptNumbers: number[];
  checkIn: string;
  checkOut: string;
  status: ReservationStatus;
}

function parseAvailabilityDocs(
  docs: { id: string; data: () => Record<string, unknown> }[]
): AvailabilityBlockDoc[] {
  return docs
    .map((d) => {
      const raw = d.data();
      if (typeof raw.checkIn !== 'string' || typeof raw.checkOut !== 'string') return null;
      const status = typeof raw.status === 'string' ? raw.status : 'pending';
      const aptNums = Array.isArray(raw.aptNumbers)
        ? raw.aptNumbers.filter((n): n is number => typeof n === 'number' && Number.isFinite(n))
        : [];
      const aptNumber = typeof raw.aptNumber === 'number' ? raw.aptNumber : aptNums[0] ?? 0;
      return {
        ref: typeof raw.ref === 'string' ? raw.ref : d.id,
        aptNumber,
        aptNumbers: aptNums.length > 0 ? aptNums : aptNumber > 0 ? [aptNumber] : [],
        checkIn: raw.checkIn,
        checkOut: raw.checkOut,
        status: status as ReservationStatus,
      } satisfies AvailabilityBlockDoc;
    })
    .filter(
      (b): b is AvailabilityBlockDoc =>
        b !== null && b.status !== 'cancelled' && b.status !== 'checked_out'
    );
}

/**
 * Fetch the latest active availability blocks directly from Firestore server.
 * When `strict` is true (pre-submit check), network failures throw so callers
 * never silently proceed on stale cached state.
 */
export async function fetchLiveAvailabilityBlocks(
  options: { strict?: boolean } = {}
): Promise<AvailabilityBlockDoc[]> {
  const q = query(collection(db, 'availability'), limit(300));
  try {
    const snap = await getDocsFromServer(q);
    return parseAvailabilityDocs(
      snap.docs.map((d) => ({ id: d.id, data: () => d.data() as Record<string, unknown> }))
    );
  } catch (err) {
    if (options.strict) {
      throw err;
    }
    const snap = await getDocs(q);
    return parseAvailabilityDocs(
      snap.docs.map((d) => ({ id: d.id, data: () => d.data() as Record<string, unknown> }))
    );
  }
}

export function findConflictingAptNumbers(
  blocks: AvailabilityBlockDoc[],
  aptNumbers: number[],
  checkIn: string,
  checkOut: string,
  excludeRef?: string
): number[] {
  const conflicts = new Set<number>();
  for (const num of aptNumbers) {
    for (const block of blocks) {
      if (excludeRef && block.ref === excludeRef) continue;
      if (block.status === 'cancelled' || block.status === 'checked_out') continue;
      const matchesApt = block.aptNumber === num || block.aptNumbers.includes(num);
      if (matchesApt && checkIn < block.checkOut && checkOut > block.checkIn) {
        conflicts.add(num);
        break;
      }
    }
  }
  return Array.from(conflicts).sort((a, b) => a - b);
}

export function normalizeAptNumbers(
  primaryAptNumber: number,
  aptNumbers?: number[]
): number[] {
  const source =
    Array.isArray(aptNumbers) && aptNumbers.length > 0 ? aptNumbers : [primaryAptNumber];
  const unique = Array.from(
    new Set(
      source
        .map((n) => Math.trunc(Number(n)))
        .filter((n) => Number.isFinite(n) && n >= 1 && n <= 9999)
    )
  ).slice(0, 77);
  if (unique.length > 0) return unique;
  const fallback = Math.trunc(Number(primaryAptNumber));
  return Number.isFinite(fallback) && fallback >= 1 && fallback <= 9999 ? [fallback] : [1];
}

function validateLiveOfferSnapshot(
  raw: Record<string, unknown>,
  checkIn: string,
  nights: number,
  apartments: { id: string; category: string }[]
): { used: number; code: string } {
  const active = raw.active === true;
  if (!active) throw new OfferRedemptionError('OFFER_INACTIVE');

  const applyInBooking = raw.applyInBooking === true;
  if (!applyInBooking) throw new OfferRedemptionError('OFFER_DISABLED_CHECKOUT');

  const used = Math.max(0, Math.round(Number(raw.used) || 0));
  const limit = Math.max(0, Math.round(Number(raw.limit) || 0));
  if (limit > 0 && used >= limit) throw new OfferRedemptionError('OFFER_EXHAUSTED');

  const validFrom = typeof raw.validFrom === 'string' ? raw.validFrom : '';
  const validTo = typeof raw.validTo === 'string' ? raw.validTo : '';
  if (validFrom && checkIn < validFrom) throw new OfferRedemptionError('OFFER_NOT_STARTED');
  if (validTo && checkIn > validTo) throw new OfferRedemptionError('OFFER_EXPIRED');

  const minNights = Math.max(1, Math.round(Number(raw.minNights) || 1));
  if (nights < minNights) throw new OfferRedemptionError('OFFER_MIN_NIGHTS');

  const scope = raw.scope === 'categories' || raw.scope === 'apartments' ? raw.scope : 'all';
  if (scope === 'categories') {
    const categories = Array.isArray(raw.categories)
      ? raw.categories.filter((c): c is string => typeof c === 'string')
      : [];
    if (categories.length === 0 || !apartments.some((apt) => categories.includes(apt.category))) {
      throw new OfferRedemptionError('OFFER_SCOPE_MISMATCH');
    }
  } else if (scope === 'apartments') {
    const apartmentIds = Array.isArray(raw.apartmentIds)
      ? raw.apartmentIds.filter((id): id is string => typeof id === 'string')
      : [];
    if (apartmentIds.length === 0 || !apartments.some((apt) => apartmentIds.includes(apt.id))) {
      throw new OfferRedemptionError('OFFER_SCOPE_MISMATCH');
    }
  }

  const code = typeof raw.code === 'string' ? raw.code.trim().toUpperCase().slice(0, 40) : '';
  return { used, code };
}

export async function createAtomicBooking(
  reservation: AdminReservation,
  aptNumbers: number[],
  offerRedemption?: AtomicOfferRedemptionOptions
): Promise<CreateAtomicBookingResult> {
  const ref = sanitizeFirestoreId(reservation.ref);
  const resolvedApts = normalizeAptNumbers(
    reservation.aptNumber,
    aptNumbers.length > 0 ? aptNumbers : reservation.aptNumbers
  );
  const primaryApt = resolvedApts[0];
  const count = Math.max(1, Math.min(77, resolvedApts.length));
  const safeOfferId = offerRedemption?.offerId
    ? sanitizeFirestoreId(offerRedemption.offerId, '')
    : '';
  const safeDiscountAmount = Math.max(
    0,
    Math.min(50000000, Math.round(offerRedemption?.discountAmount ?? reservation.discountAmount ?? 0))
  );

  const resPayload = stripUndefined({
    ref,
    guestAr: reservation.guestAr.slice(0, 160),
    guestEn: (reservation.guestEn || reservation.guestAr).slice(0, 160),
    idNumber: reservation.idNumber.slice(0, 40),
    phone: reservation.phone.slice(0, 40),
    aptNumber: primaryApt,
    aptNumbers: resolvedApts,
    apt: reservation.apt.slice(0, 240),
    aptEn: (reservation.aptEn || reservation.apt).slice(0, 240),
    apartmentsCount: count,
    guestCount: Math.max(1, Math.min(100, reservation.guestCount || 1)),
    checkIn: reservation.checkIn,
    checkOut: reservation.checkOut,
    nights: Math.max(1, Math.min(365, reservation.nights)),
    pricePerNight: Math.max(1, Math.round(reservation.pricePerNight)),
    total: Math.max(1, Math.round(reservation.total)),
    source: reservation.source.slice(0, 80),
    sourceEn: reservation.sourceEn.slice(0, 80),
    notes: reservation.notes ? reservation.notes.slice(0, 1000) : undefined,
    appliedOfferId: safeOfferId || undefined,
    appliedOfferCode: (offerRedemption?.code ?? reservation.appliedOfferCode ?? '')
      .trim()
      .toUpperCase()
      .slice(0, 40) || undefined,
    appliedOfferTitle: (offerRedemption?.title ?? reservation.appliedOfferTitle ?? '')
      .trim()
      .slice(0, 160) || undefined,
    discountAmount: safeOfferId ? safeDiscountAmount : undefined,
    status: reservation.status,
    payment: reservation.payment,
    createdAt: reservation.createdAt.slice(0, 64),
    serverCreatedAt: serverTimestamp(),
  });

  const availPayload = {
    ref,
    aptNumber: primaryApt,
    aptNumbers: resolvedApts,
    checkIn: reservation.checkIn,
    checkOut: reservation.checkOut,
    status: reservation.status,
    createdAt: serverTimestamp(),
  };

  // Reject immediately when offline so Firestore does not buffer unconfirmed writes.
  assertOnlineForWrite();

  // Final fresh server-side availability check immediately prior to committing.
  const checkConflicts = reservation.status !== 'cancelled' && reservation.status !== 'checked_out';
  if (checkConflicts) {
    const freshBlocks = await runWithWriteTimeout(fetchLiveAvailabilityBlocks({ strict: true }));
    const conflictingApts = findConflictingAptNumbers(
      freshBlocks,
      resolvedApts,
      reservation.checkIn,
      reservation.checkOut,
      ref
    );
    if (conflictingApts.length > 0) {
      throw new BookingConflictError(conflictingApts, freshBlocks);
    }
  }

  const checkPostCommitRace = async (): Promise<number[]> => {
    if (!checkConflicts) return [];
    try {
      const afterBlocks = await fetchLiveAvailabilityBlocks({ strict: false });
      const earlierOverlaps = afterBlocks.filter((b) => b.ref !== ref && b.ref < ref);
      return findConflictingAptNumbers(
        earlierOverlaps,
        resolvedApts,
        reservation.checkIn,
        reservation.checkOut,
        ref
      );
    } catch {
      return [];
    }
  };

  if (safeOfferId && offerRedemption) {
    try {
      await runWithWriteTimeout(
        runTransaction(db, async (tx) => {
          const offerRef = doc(db, 'offers', safeOfferId);
          const offerSnap = await tx.get(offerRef);
          if (!offerSnap.exists()) {
            throw new OfferRedemptionError('OFFER_NOT_FOUND');
          }
          const liveData = offerSnap.data() as Record<string, unknown>;
          const { used: currentUsed, code: liveCode } = validateLiveOfferSnapshot(
            liveData,
            reservation.checkIn,
            Math.max(1, Math.min(365, reservation.nights)),
            offerRedemption.apartments
          );

          const finalResPayload = stripUndefined({
            ...resPayload,
            appliedOfferId: safeOfferId,
            appliedOfferCode: liveCode || undefined,
            discountAmount: safeDiscountAmount,
          });

          tx.set(doc(db, 'reservations', ref), finalResPayload);
          tx.set(doc(db, 'availability', ref), availPayload);
          tx.set(doc(db, 'offer_redemptions', ref), {
            ref,
            offerId: safeOfferId,
            code: liveCode,
            discountAmount: safeDiscountAmount,
            checkIn: reservation.checkIn,
            status: reservation.status,
            createdAt: serverTimestamp(),
          });
          tx.update(offerRef, {
            used: currentUsed + 1,
            lastRedemptionRef: ref,
            updatedAt: serverTimestamp(),
          });
        })
      );
      const concurrentConflictAptNumbers = await checkPostCommitRace();
      return { concurrentConflictAptNumbers };
    } catch (error) {
      if (
        error instanceof OfferRedemptionError ||
        error instanceof BookingConflictError ||
        error instanceof ReservationSyncError
      ) {
        throw error;
      }
      handleFirestoreError(error, OperationType.CREATE, `reservations/${ref}`);
    }
  }

  try {
    const batch = writeBatch(db);
    batch.set(doc(db, 'reservations', ref), resPayload);
    batch.set(doc(db, 'availability', ref), availPayload);
    await commitWithTimeout(batch);
    const concurrentConflictAptNumbers = await checkPostCommitRace();
    return { concurrentConflictAptNumbers };
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.CREATE, `reservations/${ref}`);
  }
}

export async function updateReservationAdmin(
  reservation: AdminReservation,
  aptNumbers?: number[]
): Promise<void> {
  const ref = sanitizeFirestoreId(reservation.ref);
  const resolvedApts = normalizeAptNumbers(
    reservation.aptNumber,
    aptNumbers && aptNumbers.length > 0 ? aptNumbers : reservation.aptNumbers
  );
  const primaryApt = resolvedApts[0];
  const count = Math.max(1, Math.min(77, resolvedApts.length));

  assertOnlineForWrite();
  try {
    const batch = writeBatch(db);
    batch.update(
      doc(db, 'reservations', ref),
      stripUndefined({
        guestAr: reservation.guestAr.slice(0, 160),
        guestEn: (reservation.guestEn || reservation.guestAr).slice(0, 160),
        idNumber: reservation.idNumber.slice(0, 40),
        phone: reservation.phone.slice(0, 40),
        aptNumber: primaryApt,
        aptNumbers: resolvedApts,
        apt: reservation.apt.slice(0, 240),
        aptEn: (reservation.aptEn || reservation.apt).slice(0, 240),
        apartmentsCount: count,
        guestCount: Math.max(1, Math.min(100, reservation.guestCount || 1)),
        checkIn: reservation.checkIn,
        checkOut: reservation.checkOut,
        nights: Math.max(1, Math.min(365, reservation.nights)),
        pricePerNight: Math.max(1, Math.round(reservation.pricePerNight)),
        total: Math.max(1, Math.round(reservation.total)),
        source: reservation.source.slice(0, 80),
        sourceEn: reservation.sourceEn.slice(0, 80),
        notes: reservation.notes ? reservation.notes.slice(0, 1000) : '',
        status: reservation.status,
        payment: reservation.payment,
        appliedOfferId: reservation.appliedOfferId
          ? sanitizeFirestoreId(reservation.appliedOfferId)
          : undefined,
        appliedOfferCode: reservation.appliedOfferCode
          ? reservation.appliedOfferCode.trim().toUpperCase().slice(0, 40)
          : undefined,
        appliedOfferTitle: reservation.appliedOfferTitle
          ? reservation.appliedOfferTitle.trim().slice(0, 160)
          : undefined,
        discountAmount:
          typeof reservation.discountAmount === 'number'
            ? Math.max(0, Math.min(50000000, Math.round(reservation.discountAmount)))
            : undefined,
      })
    );
    batch.update(doc(db, 'availability', ref), {
      aptNumber: primaryApt,
      aptNumbers: resolvedApts,
      checkIn: reservation.checkIn,
      checkOut: reservation.checkOut,
      status: reservation.status,
    });
    await commitWithTimeout(batch);
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.UPDATE, `reservations/${ref}`);
  }
}

export async function updateReservationStatusCloud(
  refId: string,
  status: ReservationStatus
): Promise<void> {
  assertOnlineForWrite();
  const ref = sanitizeFirestoreId(refId);
  try {
    const batch = writeBatch(db);
    batch.update(doc(db, 'reservations', ref), { status });
    batch.update(doc(db, 'availability', ref), { status });
    await commitWithTimeout(batch);
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.UPDATE, `reservations/${ref}`);
  }
}

export async function updateReservationPaymentCloud(
  refId: string,
  payment: PaymentStatus
): Promise<void> {
  assertOnlineForWrite();
  const ref = sanitizeFirestoreId(refId);
  try {
    const batch = writeBatch(db);
    batch.update(doc(db, 'reservations', ref), { payment });
    await commitWithTimeout(batch);
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.UPDATE, `reservations/${ref}`);
  }
}

export async function deleteReservationCloud(refId: string): Promise<void> {
  assertOnlineForWrite();
  const ref = sanitizeFirestoreId(refId);
  try {
    const batch = writeBatch(db);
    batch.delete(doc(db, 'reservations', ref));
    batch.delete(doc(db, 'availability', ref));
    batch.delete(doc(db, 'offer_redemptions', ref));
    await commitWithTimeout(batch);
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.DELETE, `reservations/${ref}`);
  }
}

/** Commit an array of Firestore set operations safely within the 500-op batch limit. */
export async function commitChunkedSets(
  entries: { ref: DocumentReference; data: Record<string, unknown> }[]
): Promise<void> {
  const CHUNK_SIZE = 400;
  for (let i = 0; i < entries.length; i += CHUNK_SIZE) {
    const slice = entries.slice(i, i + CHUNK_SIZE);
    const batch = writeBatch(db);
    for (const entry of slice) {
      batch.set(entry.ref, stripUndefined(entry.data));
    }
    await batch.commit();
  }
}

/* ======================= CALENDAR RANGE FETCHING (>200 SAFE) ======================= */

export function parseReservationDoc(id: string, raw: Record<string, unknown>): AdminReservation {
  const primaryApt = typeof raw.aptNumber === 'number' ? raw.aptNumber : 1;
  const parsedAptNums = Array.isArray(raw.aptNumbers)
    ? raw.aptNumbers.filter((n): n is number => typeof n === 'number' && Number.isFinite(n) && n >= 1)
    : [];
  const mergedApts = normalizeAptNumbers(primaryApt, parsedAptNums);
  return {
    ref: typeof raw.ref === 'string' && raw.ref ? raw.ref : id,
    guestAr: typeof raw.guestAr === 'string' ? raw.guestAr : '',
    guestEn: typeof raw.guestEn === 'string' ? raw.guestEn : '',
    idNumber: typeof raw.idNumber === 'string' ? raw.idNumber : '',
    phone: typeof raw.phone === 'string' ? raw.phone : '',
    aptNumber: mergedApts[0],
    aptNumbers: mergedApts,
    apt: typeof raw.apt === 'string' ? raw.apt : '',
    aptEn: typeof raw.aptEn === 'string' ? raw.aptEn : '',
    apartmentsCount: Math.max(
      mergedApts.length,
      typeof raw.apartmentsCount === 'number' ? raw.apartmentsCount : 1
    ),
    guestCount: typeof raw.guestCount === 'number' ? raw.guestCount : 1,
    checkIn: typeof raw.checkIn === 'string' ? raw.checkIn : '',
    checkOut: typeof raw.checkOut === 'string' ? raw.checkOut : '',
    nights: typeof raw.nights === 'number' ? raw.nights : 1,
    pricePerNight: typeof raw.pricePerNight === 'number' ? raw.pricePerNight : 1,
    total: typeof raw.total === 'number' ? raw.total : 1,
    source: typeof raw.source === 'string' ? raw.source : 'الموقع الرسمي',
    sourceEn: typeof raw.sourceEn === 'string' ? raw.sourceEn : 'Direct Website',
    notes: typeof raw.notes === 'string' && raw.notes ? raw.notes : undefined,
    status: (raw.status as ReservationStatus) || 'pending',
    payment: (raw.payment as PaymentStatus) || 'awaiting',
    appliedOfferId:
      typeof raw.appliedOfferId === 'string' && raw.appliedOfferId
        ? raw.appliedOfferId
        : undefined,
    appliedOfferCode:
      typeof raw.appliedOfferCode === 'string' && raw.appliedOfferCode
        ? raw.appliedOfferCode
        : undefined,
    appliedOfferTitle:
      typeof raw.appliedOfferTitle === 'string' && raw.appliedOfferTitle
        ? raw.appliedOfferTitle
        : undefined,
    discountAmount:
      typeof raw.discountAmount === 'number' && Number.isFinite(raw.discountAmount)
        ? raw.discountAmount
        : undefined,
    createdAt: typeof raw.createdAt === 'string' ? raw.createdAt : '',
  } satisfies AdminReservation;
}

/**
 * Checks whether a reservation overlaps `[rangeStartIso, rangeEndExclusiveIso)`
 * (inclusive of checkout-morning half-cells landing on `rangeStartIso`).
 */
export function matchesCalendarRange(
  booking: Pick<AdminReservation, 'checkIn' | 'checkOut'>,
  rangeStartIso: string,
  rangeEndExclusiveIso: string
): boolean {
  if (!booking.checkIn || !booking.checkOut || booking.checkOut <= booking.checkIn) {
    return false;
  }
  return booking.checkOut >= rangeStartIso && booking.checkIn < rangeEndExclusiveIso;
}

export interface FetchReservationsRangeResult {
  reservations: AdminReservation[];
  usedFallbackIndex: boolean;
  pagesFetched: number;
}

export interface RangeQueryExecutor {
  fetchStartsInRange: (
    rangeStartIso: string,
    rangeEndExclusiveIso: string,
    pageSize: number,
    cursor?: unknown
  ) => Promise<{ items: AdminReservation[]; lastCursor?: unknown; count: number }>;
  fetchEndsInRange: (
    rangeStartIso: string,
    rangeEndExclusiveIso: string,
    pageSize: number,
    cursor?: unknown
  ) => Promise<{ items: AdminReservation[]; lastCursor?: unknown; count: number }>;
  fetchSpanningIndexed: (
    rangeStartIso: string,
    rangeEndExclusiveIso: string,
    pageSize: number,
    cursor?: unknown
  ) => Promise<{ items: AdminReservation[]; lastCursor?: unknown; count: number }>;
  fetchEndingAtOrAfter: (
    rangeEndExclusiveIso: string,
    pageSize: number,
    cursor?: unknown
  ) => Promise<{ items: AdminReservation[]; lastCursor?: unknown; count: number }>;
}

const CALENDAR_PAGE_SIZE = 200;
const CALENDAR_MAX_PAGES_PER_QUERY = 25; // up to 5,000 docs per query branch

function isMissingIndexError(err: unknown): boolean {
  const code =
    typeof err === 'object' && err !== null && 'code' in err
      ? String((err as { code?: unknown }).code ?? '').toLowerCase()
      : '';
  const msg = err instanceof Error ? err.message.toLowerCase() : String(err ?? '').toLowerCase();
  return (
    code === 'failed-precondition' ||
    msg.includes('failed-precondition') ||
    msg.includes('requires an index') ||
    msg.includes('create_composite')
  );
}

/**
 * Pure paginated coordinator combining:
 * 1) bookings starting in `[rangeStartIso, rangeEndExclusiveIso)`
 * 2) bookings checking out in `[rangeStartIso, rangeEndExclusiveIso)` (catches prior-month check-ins)
 * 3) full-month spanning bookings (`checkIn < rangeStartIso && checkOut >= rangeEndExclusiveIso`),
 *    using the composite index query first with automatic single-field fallback if index is missing.
 */
export async function fetchReservationsForRangeWithExecutor(
  rangeStartIso: string,
  rangeEndExclusiveIso: string,
  executor: RangeQueryExecutor,
  pageSize = CALENDAR_PAGE_SIZE
): Promise<FetchReservationsRangeResult> {
  const byRef = new Map<string, AdminReservation>();
  let pagesFetched = 0;
  let usedFallbackIndex = false;

  const drain = async (
    fetcher: (
      cursor?: unknown
    ) => Promise<{ items: AdminReservation[]; lastCursor?: unknown; count: number }>,
    filter?: (item: AdminReservation) => boolean
  ) => {
    let cursor: unknown = undefined;
    for (let page = 0; page < CALENDAR_MAX_PAGES_PER_QUERY; page += 1) {
      const res = await fetcher(cursor);
      pagesFetched += 1;
      for (const item of res.items) {
        if (!matchesCalendarRange(item, rangeStartIso, rangeEndExclusiveIso)) continue;
        if (filter && !filter(item)) continue;
        byRef.set(item.ref, item);
      }
      if (res.count < pageSize || !res.lastCursor) break;
      cursor = res.lastCursor;
    }
  };

  // Branches 1 & 2 rely strictly on built-in single-field indexes.
  await Promise.all([
    drain((cursor) =>
      executor.fetchStartsInRange(rangeStartIso, rangeEndExclusiveIso, pageSize, cursor)
    ),
    drain((cursor) =>
      executor.fetchEndsInRange(rangeStartIso, rangeEndExclusiveIso, pageSize, cursor)
    ),
  ]);

  // Branch 3 catches stays that started before the 1st and end on/after the 1st of next month.
  try {
    await drain((cursor) =>
      executor.fetchSpanningIndexed(rangeStartIso, rangeEndExclusiveIso, pageSize, cursor)
    );
  } catch (err) {
    if (!isMissingIndexError(err)) throw err;
    usedFallbackIndex = true;
    await drain(
      (cursor) => executor.fetchEndingAtOrAfter(rangeEndExclusiveIso, pageSize, cursor),
      (item) => item.checkIn < rangeStartIso
    );
  }

  const reservations = Array.from(byRef.values()).sort(
    (a, b) => a.checkIn.localeCompare(b.checkIn) || a.ref.localeCompare(b.ref)
  );
  return { reservations, usedFallbackIndex, pagesFetched };
}

/**
 * Fetch ALL Firestore reservations overlapping `[rangeStartIso, rangeEndExclusiveIso)`
 * without relying on the global `limit(200)` list.
 */
export async function fetchReservationsForRange(
  rangeStartIso: string,
  rangeEndExclusiveIso: string,
  options?: { availabilityAptMap?: Record<string, number[]> }
): Promise<FetchReservationsRangeResult> {
  assertOnlineForWrite();

  const runPaged = async (constraints: QueryConstraint[], cursor?: unknown) => {
    const base = [
      ...constraints,
      ...(cursor ? [startAfter(cursor as QueryDocumentSnapshot)] : []),
      limit(CALENDAR_PAGE_SIZE),
    ];
    const q = query(collection(db, 'reservations'), ...base);
    const snap = await runWithWriteTimeout(getDocsFromServer(q), 20_000);
    const items = snap.docs.map((d) => {
      const parsed = parseReservationDoc(d.id, d.data() as Record<string, unknown>);
      const availApts = options?.availabilityAptMap?.[parsed.ref];
      if (availApts && availApts.length > 0 && (!parsed.aptNumbers || parsed.aptNumbers.length <= 1)) {
        const merged = normalizeAptNumbers(parsed.aptNumber, availApts);
        return {
          ...parsed,
          aptNumber: merged[0],
          aptNumbers: merged,
          apartmentsCount: Math.max(merged.length, parsed.apartmentsCount || 1),
        };
      }
      return parsed;
    });
    return {
      items,
      lastCursor: snap.docs.length > 0 ? snap.docs[snap.docs.length - 1] : undefined,
      count: snap.docs.length,
    };
  };

  const executor: RangeQueryExecutor = {
    fetchStartsInRange: (start, end, _ps, cursor) =>
      runPaged(
        [
          where('checkIn', '>=', start),
          where('checkIn', '<', end),
          orderBy('checkIn', 'asc'),
        ],
        cursor
      ),
    fetchEndsInRange: (start, end, _ps, cursor) =>
      runPaged(
        [
          where('checkOut', '>=', start),
          where('checkOut', '<', end),
          orderBy('checkOut', 'asc'),
        ],
        cursor
      ),
    fetchSpanningIndexed: (start, end, _ps, cursor) =>
      runPaged(
        [
          where('checkOut', '>=', end),
          where('checkIn', '<', start),
          orderBy('checkOut', 'asc'),
          orderBy('checkIn', 'asc'),
        ],
        cursor
      ),
    fetchEndingAtOrAfter: (end, _ps, cursor) =>
      runPaged(
        [
          where('checkOut', '>=', end),
          orderBy('checkOut', 'asc'),
        ],
        cursor
      ),
  };

  try {
    return await fetchReservationsForRangeWithExecutor(
      rangeStartIso,
      rangeEndExclusiveIso,
      executor,
      CALENDAR_PAGE_SIZE
    );
  } catch (error) {
    if (error instanceof ReservationSyncError) throw error;
    handleFirestoreError(error, OperationType.LIST, 'reservations');
  }
}
