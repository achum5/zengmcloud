// PHONE MESSAGES THAT WAIT FOR A GAME'S LIVE PART TO END.
//
// A day's news goes out when the day ends (notifications.ts), and under auto
// play's real clock its last games can still be live then, on every device. A
// message about one of those carries when it may be sent (notBefore), and
// waits here: in the room, so that it goes out whatever becomes of the device
// that wrote it. That device sends it when the time comes; any other in the
// room does a minute later if it's still there. Each has an id only one push
// can be made under, so the league gets it once.

import { roomNow } from "../../../common/roomClock.ts";
import { syncDebugLog } from "./debugLog.ts";
import type { SyncNotification } from "./notifications.ts";

export type LateNotice = SyncNotification & {
	id: string;
	notBefore: number;
	authorId: string;
};

export type LateNoticeTransport = {
	clientId: string;
	// The room's one list of them.
	parkNotice?(notice: LateNotice): Promise<void>;
	fetchNotices?(): Promise<LateNotice[]>;
	dropNotices?(ids: string[]): Promise<void>;
};

const OTHERS_AFTER_MS = 60_000;
// (So that a room full of devices doesn't all ask at once.)
const OTHERS_SPREAD_MS = 30_000;
const RETRY_MS = 30_000;
// Looked at again this often at the least: the clock may be set meanwhile.
const LONGEST_WAIT_MS = 5 * 60_000;
// Nobody was here to send it: it's no news any more.
const STALE_MS = 12 * 60 * 60_000;

export const createLateNotices = ({
	transport,
	send,
	now = roomNow,
	random = Math.random,
}: {
	transport: () => LateNoticeTransport;
	// False: already sent, by another device.
	send: (notice: SyncNotification) => Promise<boolean | undefined>;
	now?: () => number;
	random?: () => number;
}) => {
	const waiting = new Map<string, LateNotice>();
	const spread = OTHERS_AFTER_MS + random() * OTHERS_SPREAD_MS;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let lookAt = Infinity;
	let retryAt = -Infinity;
	let running = false;
	let stopped = false;

	const dueAt = (notice: LateNotice) =>
		Math.max(
			retryAt,
			notice.notBefore +
				(notice.authorId === transport().clientId ? 0 : spread),
		);

	const arm = () => {
		clearTimeout(timer);
		const next = Math.min(lookAt, ...[...waiting.values()].map(dueAt));
		if (stopped || next === Infinity) {
			return;
		}
		timer = setTimeout(
			run,
			Math.min(LONGEST_WAIT_MS, Math.max(0, next - now())),
		);
		(timer as { unref?: () => void }).unref?.();
	};

	const run = async () => {
		if (running || stopped) {
			return;
		}
		running = true;
		const done: string[] = [];
		try {
			if (now() >= lookAt) {
				lookAt = Infinity;
				for (const notice of (await transport().fetchNotices?.()) ?? []) {
					waiting.set(notice.id, notice);
				}
			}
			for (const notice of waiting.values()) {
				if (stopped || dueAt(notice) > now()) {
					continue;
				}
				const { id, authorId, notBefore, ...message } = notice;
				if (now() - notBefore < STALE_MS) {
					const sent = await send({ ...message, onceId: id });
					syncDebugLog("notice:late-sent", { id, first: sent !== false });
				}
				done.push(id);
				waiting.delete(id);
			}
		} catch (error) {
			retryAt = now() + RETRY_MS;
			syncDebugLog("notice:late-failed", { error: String(error) });
		}
		try {
			if (done.length > 0) {
				await transport().dropNotices?.(done);
			}
		} catch {
			// (Sent once whoever finds it there.)
		} finally {
			running = false;
			arm();
		}
	};

	return {
		hold: async (notice: SyncNotification & { notBefore: number }) => {
			const late: LateNotice = {
				...notice,
				id: `late-${crypto.randomUUID()}`,
				authorId: transport().clientId,
			};
			waiting.set(late.id, late);
			arm();
			try {
				await transport().parkNotice?.(late);
			} catch (error) {
				// (This device still has it.)
				syncDebugLog("notice:park-failed", { error: String(error) });
			}
		},
		// What's waiting in the room, looked at: on connecting, and (`after`) a
		// while after a game that was on past the end of its day is over.
		look: (after = false) => {
			lookAt = Math.min(lookAt, after ? now() + spread : now());
			arm();
		},
		stop: () => {
			stopped = true;
			clearTimeout(timer);
		},
	};
};
