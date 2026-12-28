import {
	doc,
	onSnapshot,
	serverTimestamp,
	type DocumentData,
	type Firestore,
} from "firebase/firestore";
import { runTransaction } from "./untilReplaced.ts";
import { getAuth } from "firebase/auth";
import type {
	OrderAnswer,
	SentOrder,
	ServerOrder,
} from "../../../common/leagueServer.ts";
import type { getFirebaseApp } from "./firebaseApp.ts";
import { askCloud } from "./askCloud.ts";
import { NotSent } from "./serverOrders.ts";

// Orders to a league's server (serverOrders.ts), as its room keeps them.

const orderRef = (db: Firestore, code: string, place: string) =>
	doc(db, "leagues", code, "orders", place);

// Who somebody is can be asked by those who have no part in the league as well.
// For that the room has one place a device, which takes its next once the last
// is answered (server/rules.ts).
const DOOR = new Set(["hello", "password"]);
const DOOR_TRIES = 3;
const DOOR_PAUSE_MS = 2500;

const pause = (ms: number) =>
	new Promise<void>((resolve) => {
		setTimeout(resolve, ms);
	});

const within = <T>(promise: Promise<T>, ms: number): Promise<T> => {
	const { promise: late, reject } = Promise.withResolvers<never>();
	const timeout = setTimeout(() => {
		reject(new Error(`Timed out after ${ms}ms`));
	}, ms);
	return Promise.race([promise, late]).finally(() => {
		clearTimeout(timeout);
	});
};

const isDenied = (error: unknown) =>
	(error as { code?: unknown }).code === "permission-denied";

// ONE ORDER, ONCE, AND SAID TO BE SENT IF IT IS THERE.
//
// A line can drop with the order already in the room and only the word of it
// lost. The room takes an order once, so sending it again is turned down - and
// a GM told so pressed again, for a second day simmed. So whenever a try goes
// wrong the room is asked whether it has it, and it's sent again only when it
// surely hasn't.
//
// (In a transaction, which fails offline where a plain write would wait in the
// queue and go out whenever: a sim asked for is wanted now or not. Each try is
// one: what the SDK would try again by itself, it would without looking.)
const TRY_MS = 8000;
const TRY_AGAIN_MS = 1000;
const TRY_FOR_MS = 20_000;

// Undefined: it can't be told.
const isThere = async (
	db: Firestore,
	code: string,
	{ place, param }: SentOrder,
): Promise<boolean | undefined> => {
	try {
		const snapshot = await within(
			askCloud(db, orderRef(db, code, place)),
			TRY_MS,
		);
		return snapshot.data()?.param === param;
	} catch (error) {
		// (One that isn't there is nobody's to read.)
		return isDenied(error) ? false : undefined;
	}
};

export const putOrder = async (
	db: Firestore,
	code: string,
	id: string,
	{ tid, name, param, key, uid }: ServerOrder,
): Promise<SentOrder> => {
	const atDoor = DOOR.has(name);
	const sent = {
		place: atDoor ? `door_${uid}` : id,
		param: JSON.stringify(
			atDoor ? { ...(param as object), id } : (param ?? null),
		),
	};
	const till = Date.now() + TRY_FOR_MS;
	for (let tries = 1; ; tries++) {
		try {
			await within(
				runTransaction(
					db,
					async (transaction) => {
						transaction.set(orderRef(db, code, sent.place), {
							tid,
							name,
							param: sent.param,
							...(key === undefined ? {} : { key }),
							...(uid === undefined ? {} : { uid }),
							answer: null,
							at: serverTimestamp(),
						});
					},
					{ maxAttempts: 1 },
				),
				TRY_MS,
			);
			return sent;
		} catch (error) {
			let there = await isThere(db, code, sent);
			while (there === undefined && Date.now() < till) {
				await pause(TRY_AGAIN_MS);
				there = await isThere(db, code, sent);
			}
			if (there) {
				return sent;
			}
			if (there === undefined) {
				throw new NotSent(
					"Couldn't reach the league's server. Check your connection, and whether it was done, before you try again.",
				);
			}
			if (
				isDenied(error) ? !atDoor || tries >= DOOR_TRIES : Date.now() >= till
			) {
				throw error;
			}
			await pause(isDenied(error) ? DOOR_PAUSE_MS : TRY_AGAIN_MS);
		}
	}
};

const answerIn = (
	data: DocumentData | undefined,
	{ param }: SentOrder,
): OrderAnswer | undefined =>
	data?.param === param ? (data.answer ?? undefined) : undefined;

export const readAnswer = async (
	db: Firestore,
	code: string,
	sent: SentOrder,
): Promise<OrderAnswer | undefined> =>
	answerIn((await askCloud(db, orderRef(db, code, sent.place))).data(), sent);

export const onAnswer = (
	db: Firestore,
	code: string,
	sent: SentOrder,
	answered: (answer: OrderAnswer) => void,
	heard: () => void = () => {},
) =>
	onSnapshot(
		orderRef(db, code, sent.place),
		(snapshot) => {
			heard();
			const answer = answerIn(snapshot.data(), sent);
			if (answer) {
				answered(answer);
			}
		},
		(error) => {
			console.error("Order answer subscription failed", error);
		},
	);

// False: it didn't come.
export const callServer = async (
	app: ReturnType<typeof getFirebaseApp>,
	code: string,
	url: string,
) => {
	const user = getAuth(app).currentUser;
	if (!user) {
		return false;
	}
	const { ok } = await fetch(`${url}/wake/${code}`, {
		method: "POST",
		headers: { Authorization: `Bearer ${await user.getIdToken()}` },
	});
	return ok;
};
