import { initializeApp } from "firebase/app";
import {
  getFirestore,
  collection,
  doc,
  addDoc,
  updateDoc,
  deleteDoc,
  getDocs,
  getDoc,
  query,
  where,
  runTransaction,
  serverTimestamp,
  setDoc,
  onSnapshot,
} from "firebase/firestore";

// ── Firebase config ──────────────────────────────────────────────────────────
// Firebase project: setsenkhan-b00e5
const firebaseConfig = {
  apiKey: "AIzaSyBqGYQRUtZKg5BJ7cOriGJbv0nMjQNDGg4",
  authDomain: "setsenkhan-b00e5.firebaseapp.com",
  projectId: "setsenkhan-b00e5",
  storageBucket: "setsenkhan-b00e5.firebasestorage.app",
  messagingSenderId: "727491021579",
  appId: "1:727491021579:web:3dd05bb37736e5ac14b00e",
  measurementId: "G-Y0CLH515E4",
};

// Total number of bib numbers available (shared pool across ALL age groups).
// Users pick their own number from a live grid — like choosing a cinema seat.
export const MAX_HORSE_NUMBER = 500;
// "Морь тавиач" (handler) numbers — ONE shared pool across all age groups,
// auto-assigned instantly on a Yes/No question (unchanged).
export const MAX_TAVIACH = 100;

const app = initializeApp(firebaseConfig);
const db  = getFirestore(app);

// ── Collection refs ──────────────────────────────────────────────────────────
const usersCol  = collection(db, "users");
const horsesCol = collection(db, "horses");
const taviachSeqRef = doc(db, "meta", "taviach_sequences"); // { nextTaviach, reservedNumbers }
const settingsRef   = doc(db, "meta", "settings");          // { regDeadline, blockedHorseNumbers, ageGroupDeadlines }
const numberPoolRef = doc(db, "meta", "number_pool");
// Shape: { confirmed: [numbers with an actual saved horse doc], locks: { "23": timestampMs } }
// A "lock" is a temporary hold made the instant someone taps a number, before
// they've finished/submitted the form. Locks auto-expire after LOCK_TTL_MS so
// an abandoned selection (closed tab, gave up partway through) frees the
// number back up on its own — no permanent "stuck" numbers.
const LOCK_TTL_MS = 10 * 60 * 1000; // 10 minutes
export { LOCK_TTL_MS };

// ── Helpers ──────────────────────────────────────────────────────────────────

/**
 * Atomically claim a SPECIFIC horse number chosen by the user (like picking a
 * movie seat). Throws if that number is already permanently confirmed,
 * actively locked by someone else within the last LOCK_TTL_MS, or has been
 * set aside by the admin (blockedHorseNumbers). Expired locks are ignored
 * (auto-released).
 */
export async function claimHorseNumber(num) {
  if (!num || num < 1 || num > MAX_HORSE_NUMBER) throw new Error("Дугаар буруу байна");
  const blockedSnap = await getDoc(settingsRef);
  const blocked = new Set(blockedSnap.exists() ? (blockedSnap.data().blockedHorseNumbers || []) : []);
  if (blocked.has(num)) throw new Error("Энэ дугаар нөөцлөгдсөн байна. Өөр дугаар сонгоно уу.");

  return await runTransaction(db, async (tx) => {
    const snap = await tx.get(numberPoolRef);
    const data = snap.exists() ? snap.data() : { confirmed: [], locks: {} };
    const confirmed = data.confirmed || [];
    const locks = data.locks || {};
    if (confirmed.includes(num)) {
      throw new Error("Энэ дугаарыг өөр хэрэглэгч аль хэдийн бүртгүүлчихсэн байна. Өөр дугаар сонгоно уу.");
    }
    const lockedAt = locks[String(num)];
    if (lockedAt && Date.now() - lockedAt < LOCK_TTL_MS) {
      throw new Error("Энэ дугаарыг яг одоо өөр хэрэглэгч сонгож байна. Түр хүлээгээд дахин оролдоно уу.");
    }
    tx.set(numberPoolRef, { confirmed, locks: { ...locks, [String(num)]: Date.now() } }, { merge: true });
    return num;
  });
}

/** Release a temporarily-locked (not yet submitted) horse number — abandoned selection. */
export async function releaseHorseNumber(num) {
  if (!num) return;
  await runTransaction(db, async (tx) => {
    const snap = await tx.get(numberPoolRef);
    if (!snap.exists()) return;
    const data = snap.data();
    const locks = { ...(data.locks || {}) };
    delete locks[String(num)];
    tx.set(numberPoolRef, { ...data, locks }, { merge: true });
  });
}

/** Move a number from "locked" to permanently "confirmed" — called once a horse is actually saved. */
async function confirmHorseNumber(num) {
  await runTransaction(db, async (tx) => {
    const snap = await tx.get(numberPoolRef);
    const data = snap.exists() ? snap.data() : { confirmed: [], locks: {} };
    const confirmed = data.confirmed || [];
    const locks = { ...(data.locks || {}) };
    delete locks[String(num)];
    tx.set(numberPoolRef, {
      confirmed: confirmed.includes(num) ? confirmed : [...confirmed, num],
      locks,
    }, { merge: true });
  });
}

/** Permanently free up a number — used when admin deletes a registration. */
async function releaseConfirmedNumber(num) {
  if (!num) return;
  await runTransaction(db, async (tx) => {
    const snap = await tx.get(numberPoolRef);
    if (!snap.exists()) return;
    const data = snap.data();
    const confirmed = (data.confirmed || []).filter(n => n !== num);
    tx.set(numberPoolRef, { ...data, confirmed }, { merge: true });
  });
}

/**
 * Live-subscribe to the number pool ({confirmed, locks}) so the selection grid can
 * compute, in real time, which numbers are genuinely unavailable right now.
 * Returns an unsubscribe function.
 */
export function subscribeToNumberPool(callback) {
  return onSnapshot(numberPoolRef, (snap) => {
    callback(snap.exists() ? snap.data() : { confirmed: [], locks: {} });
  }, (err) => console.error("subscribeToNumberPool error:", err));
}

/**
 * Repair tool: rebuild the "confirmed" list from the horses actually saved in
 * Firestore, and wipe all locks. Use this if numbers ever look stuck/out of
 * sync (e.g. someone closed the tab mid-selection).
 */
export async function reconcileNumberPool() {
  const snap = await getDocs(horsesCol);
  const realNumbers = snap.docs.map(d => d.data().number).filter(n => typeof n === "number");
  await setDoc(numberPoolRef, { confirmed: realNumbers, locks: {} });
  return realNumbers.length;
}

/** Get the list of horse numbers the admin has set aside — never available to pick. */
export async function getBlockedHorseNumbers() {
  const snap = await getDoc(settingsRef);
  return snap.exists() ? (snap.data().blockedHorseNumbers || []) : [];
}

/** Set the full list of horse numbers to set aside (replaces the previous list). */
export async function setBlockedHorseNumbers(numbers) {
  await setDoc(settingsRef, { blockedHorseNumbers: numbers }, { merge: true });
}

/**
 * Atomically grab the next "Морь тавиач" (handler) number — ONE shared pool
 * (1..MAX_TAVIACH) across all age groups.
 */
async function getNextTaviachNumber() {
  return await runTransaction(db, async (tx) => {
    const snap = await tx.get(taviachSeqRef);
    const data = snap.exists() ? snap.data() : { nextTaviach: 1, reservedNumbers: [] };
    const reserved = (data.reservedNumbers || []).filter(n => typeof n === 'number');

    if (reserved.length > 0) {
      const sorted = [...reserved].sort((a, b) => a - b);
      const num = sorted[0];
      const remaining = sorted.slice(1);
      tx.set(taviachSeqRef, { ...data, reservedNumbers: remaining }, { merge: true });
      return num;
    }

    const next = data.nextTaviach || 1;
    if (next > MAX_TAVIACH) throw new Error("Тавиачийн дугаар дууссан байна! (1–" + MAX_TAVIACH + ")");
    tx.set(taviachSeqRef, { ...data, nextTaviach: next + 1 }, { merge: true });
    return next;
  });
}

export { getNextTaviachNumber };

/** Release a previously-assigned (but not yet used) taviach number back into the pool. */
export async function releaseTaviachNumber(num) {
  if (!num) return;
  await runTransaction(db, async (tx) => {
    const snap = await tx.get(taviachSeqRef);
    const data = snap.exists() ? snap.data() : { nextTaviach: 1, reservedNumbers: [] };
    const reserved = data.reservedNumbers || [];
    if (!reserved.includes(num)) {
      tx.set(taviachSeqRef, { ...data, reservedNumbers: [...reserved, num] }, { merge: true });
    }
  });
}

/**
 * How many taviach numbers are currently issued (active, not released) — used
 * by the UI to show "X/200" and disable the option once the pool is exhausted.
 */
export async function getTaviachIssuedCount() {
  const snap = await getDoc(taviachSeqRef);
  if (!snap.exists()) return 0;
  const data = snap.data();
  const issued = (data.nextTaviach || 1) - 1 - (data.reservedNumbers || []).length;
  return Math.max(0, issued);
}

/**
 * Repair tool: rebuild the taviach counter directly from the taviach numbers
 * actually attached to real horse documents, clearing any drift caused by an
 * abandoned session (someone tapped "Тийм", claiming a number, then closed the
 * tab before finishing registration — that number is never releasable
 * automatically, so it can appear "skipped").
 * Returns the highest taviach number found in real data.
 */
export async function reconcileTaviachSequence() {
  const snap = await getDocs(horsesCol);
  let maxNum = 0;
  snap.docs.forEach(d => {
    const h = d.data();
    if (h.taviachNum) maxNum = Math.max(maxNum, h.taviachNum);
  });
  await setDoc(taviachSeqRef, { nextTaviach: maxNum + 1, reservedNumbers: [] }, { merge: false });
  return maxNum;
}

// ── USER ─────────────────────────────────────────────────────────────────────

/**
 * Find existing user by phone or create new one.
 * Returns user object with Firestore id.
 */
export async function loginOrCreateUser({ surname, givenName, phone }) {
  const q = query(usersCol, where("phone", "==", phone));
  const snap = await getDocs(q);
  if (!snap.empty) {
    const d = snap.docs[0];
    return { id: d.id, ...d.data() };
  }
  const ref = await addDoc(usersCol, {
    surname,
    givenName,
    name: `${surname} ${givenName}`,
    phone,
    createdAt: serverTimestamp(),
  });
  return { id: ref.id, surname, givenName, name: `${surname} ${givenName}`, phone };
}

// ── HORSES ───────────────────────────────────────────────────────────────────

/**
 * Register a horse. The horse number was already chosen by the user and
 * claimed (via claimHorseNumber) before this is called — passed in via
 * formData.number. Payment is a separate step handled afterward; `paid`
 * starts false and is flipped true by an admin once they've confirmed the
 * bank transfer.
 */
export async function registerHorse(userId, phone, ageGroupId, ageGroupName, formData) {
  const number = formData.number;
  if (!number) throw new Error("Дугаар сонгогдоогүй байна");

  // If a taviach number was already assigned when the user picked "Тийм" in the form,
  // reuse it as-is. Otherwise (fallback), assign one now.
  let taviachNum = formData.taviachNum || 0;
  if (formData.taviachRequested && !taviachNum) {
    taviachNum = await getNextTaviachNumber();
  }

  const horse = {
    ...formData,
    number,
    taviachNum,
    ageGroupId,
    ageGroupName,
    userId,
    ownerPhone: phone,
    confirmed: true,
    paid: false,
    createdAt: serverTimestamp(),
  };
  delete horse.taviachRequested;

  const ref = await addDoc(horsesCol, horse);
  try { await confirmHorseNumber(number); } catch(e){ console.error("confirmHorseNumber error:", e); }
  return { id: ref.id, ...horse };
}

/** Mark a single horse's payment as confirmed (or unconfirmed) — admin action. */
export async function setHorsePaid(horseId, paid = true) {
  await updateDoc(doc(db, "horses", horseId), { paid });
}

/** Mark several horses' payment as confirmed (or unconfirmed) at once — admin bulk action. */
export async function setHorsesPaid(horseIds, paid = true) {
  await Promise.all(horseIds.map(id => updateDoc(doc(db, "horses", id), { paid })));
}

/**
 * Get all horses for a user.
 */
export async function getMyHorses(phone) {
  const q = query(horsesCol, where("ownerPhone", "==", phone));
  const snap = await getDocs(q);
  const horses = snap.docs.map(d => ({ id: d.id, ...d.data() }));
  return horses.sort((a,b)=>{
    const ta = a.createdAt?.toMillis ? a.createdAt.toMillis() : 0;
    const tb = b.createdAt?.toMillis ? b.createdAt.toMillis() : 0;
    return ta - tb;
  });
}

/**
 * Live-subscribe to a user's own horses — so when admin confirms payment on
 * their end, the rider's screen updates instantly without needing a manual
 * refresh. Returns an unsubscribe function.
 */
export function subscribeToMyHorses(phone, callback) {
  const q = query(horsesCol, where("ownerPhone", "==", phone));
  return onSnapshot(q, (snap) => {
    const horses = snap.docs.map(d => ({ id: d.id, ...d.data() }));
    horses.sort((a,b)=>{
      const ta = a.createdAt?.toMillis ? a.createdAt.toMillis() : 0;
      const tb = b.createdAt?.toMillis ? b.createdAt.toMillis() : 0;
      return ta - tb;
    });
    callback(horses);
  }, (err) => console.error("subscribeToMyHorses error:", err));
}

// ── EXPLAINER ────────────────────────────────────────────────────────────────

/**
 * Get all confirmed horses (for explainer / public results).
 * Optionally filter by ageGroupId or search string.
 */
export async function getConfirmedHorses({ ageGroupId = null, search = "" } = {}) {
  const snap = await getDocs(horsesCol);
  let horses = snap.docs.map(d => ({ id: d.id, ...d.data() })).sort((a,b)=>(a.number||0)-(b.number||0));

  if (ageGroupId) horses = horses.filter(h => h.ageGroupId === ageGroupId);

  if (search.trim()) {
    const s = search.toLowerCase();
    horses = horses.filter(h =>
      String(h.number).includes(s) ||
      (h.horseName  || "").toLowerCase().includes(s) ||
      (h.uyaachName || "").toLowerCase().includes(s) ||
      (h.riderName  || "").toLowerCase().includes(s) ||
      (h.ownerName  || "").toLowerCase().includes(s)
    );
  }
  return horses;
}

// ── ADMIN ────────────────────────────────────────────────────────────────────

/** Get ALL horses (admin only). */
export async function getAllHorses() {
  const snap = await getDocs(horsesCol);
  const horses = snap.docs.map(d => ({ id: d.id, ...d.data() }));
  return horses.sort((a,b)=>(a.number||0)-(b.number||0));
}

/**
 * Delete a horse registration. Permanently releases its number back into the
 * pool so it can be picked by someone else.
 */
export async function deleteHorse(h) {
  await deleteDoc(doc(db, "horses", h.fbId || h.id));
  try {
    if (h.number) {
      await releaseConfirmedNumber(h.number);
    }
    if (h.taviachNum) {
      await releaseTaviachNumber(h.taviachNum);
    }
  } catch (e) { console.error("Release number error:", e); }
}

/** Get admin stats. */
export async function getAdminStats() {
  const all = await getAllHorses();
  const byAge = {};
  all.forEach(h => {
    if (!byAge[h.ageGroupName]) byAge[h.ageGroupName] = 0;
    byAge[h.ageGroupName]++;
  });
  const unpaidCount = all.filter(h => !h.paid).length;
  return {
    total: all.length,
    remaining: Math.max(0, MAX_HORSE_NUMBER - all.length),
    unpaidCount,
    byAge,
  };
}

// ── REGISTRATION DEADLINE ───────────────────────────────────────────────────

export async function saveDeadline(isoString) {
  await setDoc(settingsRef, { regDeadline: isoString }, { merge: true });
}

export async function getDeadline() {
  const snap = await getDoc(settingsRef);
  return snap.exists() ? snap.data().regDeadline || null : null;
}

export async function clearDeadline() {
  await updateDoc(settingsRef, { regDeadline: null });
}

/**
 * Per-age-group deadlines — lets the admin close registration for specific age
 * groups while the rest stay open, independent of the global deadline above.
 */
export async function saveAgeGroupDeadline(ageGroupId, isoString) {
  const snap = await getDoc(settingsRef);
  const current = snap.exists() ? (snap.data().ageGroupDeadlines || {}) : {};
  await setDoc(settingsRef, { ageGroupDeadlines: { ...current, [String(ageGroupId)]: isoString } }, { merge: true });
}

export async function clearAgeGroupDeadline(ageGroupId) {
  const snap = await getDoc(settingsRef);
  const current = snap.exists() ? (snap.data().ageGroupDeadlines || {}) : {};
  const next = { ...current };
  delete next[String(ageGroupId)];
  await setDoc(settingsRef, { ageGroupDeadlines: next }, { merge: true });
}

export async function getAgeGroupDeadlines() {
  const snap = await getDoc(settingsRef);
  return snap.exists() ? (snap.data().ageGroupDeadlines || {}) : {};
}
