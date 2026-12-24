import {
	doc,
	getDocFromServer,
	onSnapshot,
	runTransaction,
	serverTimestamp,
	type DocumentData,
	type Firestore,
} from "firebase/firestore";
import { getAuth } from "firebase/auth";
import type {
	OrderAnswer,
	SentOrder,
	ServerOrder,
} from "../../../common/leagueServer.ts";
import type { getFirebaseApp } from "./firebaseApp.ts";

// Orders to a league's server (serverOrders.ts), as its room keeps them.

const orderRef = (db: Firestore, code: string, place: string) =>
	doc(db, "leagues", code, "orders", place);

// Who somebody is can be asked by those who have no part in the league as well.
// For that the room has one place a device, which takes its next once the last
// is answered (server/rules.ts).
const DOOR = new Set(["hello", "password"]);
const DOOR_TRIES = 3;
const DOOR_PAUSE_MS = 2500;

// (In a transaction, which fails offline where a plain write would wait in the
// queue and go out whenever: a sim asked for is wanted now or not.)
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
	for (let tries = 1; ; tries++) {
		try {
			await runTransaction(db, async (transaction) => {
				transaction.set(orderRef(db, code, sent.place), {
					tid,
					name,
					param: sent.param,
					...(key === undefined ? {} : { key }),
					...(uid === undefined ? {} : { uid }),
					answer: null,
					at: serverTimestamp(),
				});
			});
			return sent;
		} catch (error) {
			if (
				!atDoor ||
				tries === DOOR_TRIES ||
				(error as { code?: unknown }).code !== "permission-denied"
			) {
				throw error;
			}
			await new Promise((resolve) => {
				setTimeout(resolve, DOOR_PAUSE_MS);
			});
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
	answerIn(
		(await getDocFromServer(orderRef(db, code, sent.place))).data(),
		sent,
	);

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
